package store

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *clock) Advance(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

func open(t *testing.T, dir string, mod ...func(*Options)) *DB {
	t.Helper()
	o := Options{Dir: dir, Sync: SyncNever}
	for _, m := range mod {
		m(&o)
	}
	d, err := Open(o)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return d
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// crashCopy snapshots the directory as it is on disk right now, without
// closing the db - what a process kill would leave behind.
func crashCopy(t *testing.T, dir string) string {
	t.Helper()
	dst := t.TempDir()
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if e.Name() == "LOCK" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func TestStringsAndTTL(t *testing.T) {
	clk := &clock{t: time.Unix(1_000_000, 0)}
	d := open(t, t.TempDir(), func(o *Options) { o.Now = clk.Now })
	defer d.Close()

	if _, ok, _ := d.Get("a"); ok {
		t.Fatal("missing key found")
	}
	d.Set("a", "1", 0)
	d.Set("b", "x", 10*time.Second)
	if v, ok, _ := d.Get("a"); !ok || v != "1" {
		t.Fatalf("a=%q %v", v, ok)
	}
	clk.Advance(11 * time.Second)
	if _, ok, _ := d.Get("b"); ok {
		t.Fatal("expired key visible")
	}
	if ex, _ := d.Exists("b"); ex {
		t.Fatal("expired key exists")
	}
	if ok, _ := d.Expire("a", 5*time.Second); !ok {
		t.Fatal("expire existing")
	}
	if ok, _ := d.Expire("nope", time.Second); ok {
		t.Fatal("expire missing")
	}
	clk.Advance(6 * time.Second)
	if _, ok, _ := d.Get("a"); ok {
		t.Fatal("a should have expired")
	}
	if n := d.PurgeExpired(); n < 1 {
		t.Fatalf("purged %d", n)
	}
}

func TestIncr(t *testing.T) {
	d := open(t, t.TempDir())
	defer d.Close()
	if n, _ := d.Incr("c", 1); n != 1 {
		t.Fatal(n)
	}
	if n, _ := d.Incr("c", 5); n != 6 {
		t.Fatal(n)
	}
	if n, _ := d.Incr("c", -2); n != 4 {
		t.Fatal(n)
	}
	d.Set("s", "abc", 0)
	if _, err := d.Incr("s", 1); !errors.Is(err, ErrNotInteger) {
		t.Fatalf("want ErrNotInteger, got %v", err)
	}
}

func TestListQueueSemantics(t *testing.T) {
	d := open(t, t.TempDir())
	defer d.Close()
	for i := 1; i <= 3; i++ {
		d.LPush("q", fmt.Sprint(i))
	}
	// LPush + RPop = FIFO
	for _, want := range []string{"1", "2", "3"} {
		if v, ok, _ := d.RPop("q"); !ok || v != want {
			t.Fatalf("got %q %v want %s", v, ok, want)
		}
	}
	if _, ok, _ := d.RPop("q"); ok {
		t.Fatal("pop on empty")
	}
	if n, _ := d.LLen("q"); n != 0 {
		t.Fatal(n)
	}
	d.RPush("t", "a")
	d.RPush("t", "b")
	d.LPush("t", "z")
	got, _ := d.LRange("t", 0, -1)
	if !reflect.DeepEqual(got, []string{"z", "a", "b"}) {
		t.Fatal(got)
	}
	got, _ = d.LRange("t", -2, -1)
	if !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatal(got)
	}
	got, _ = d.LRange("t", 5, 9)
	if len(got) != 0 {
		t.Fatal(got)
	}
	if v, _, _ := d.LPop("t"); v != "z" {
		t.Fatal(v)
	}
	// growth across the ring boundary
	for i := 0; i < 100; i++ {
		d.LPush("big", fmt.Sprint(i))
	}
	for i := 0; i < 100; i++ {
		if v, _, _ := d.RPop("big"); v != fmt.Sprint(i) {
			t.Fatalf("i=%d got %s", i, v)
		}
	}
}

func TestSetsAndZSets(t *testing.T) {
	d := open(t, t.TempDir())
	defer d.Close()
	if added, _ := d.SAdd("s", "b"); !added {
		t.Fatal()
	}
	if added, _ := d.SAdd("s", "b"); added {
		t.Fatal("duplicate add")
	}
	d.SAdd("s", "a")
	if m, _ := d.SMembers("s"); !reflect.DeepEqual(m, []string{"a", "b"}) {
		t.Fatal(m)
	}
	if n, _ := d.SCard("s"); n != 2 {
		t.Fatal(n)
	}
	if ok, _ := d.SRem("s", "a"); !ok {
		t.Fatal()
	}
	if ok, _ := d.SRem("s", "zz"); ok {
		t.Fatal()
	}
	if in, _ := d.SIsMember("s", "b"); !in {
		t.Fatal()
	}

	d.ZAdd("z", "m1", 30)
	d.ZAdd("z", "m2", 10)
	d.ZAdd("z", "m3", 20)
	if r, _ := d.ZRange("z", 0, -1); !reflect.DeepEqual(r, []string{"m2", "m3", "m1"}) {
		t.Fatal(r)
	}
	d.ZAdd("z", "m1", 5) // re-score
	if r, _ := d.ZRange("z", 0, 0); !reflect.DeepEqual(r, []string{"m1"}) {
		t.Fatal(r)
	}
	if sc, ok, _ := d.ZScore("z", "m3"); !ok || sc != 20 {
		t.Fatal(sc, ok)
	}
	if _, ok, _ := d.ZScore("z", "nope"); ok {
		t.Fatal()
	}
	d.ZRem("z", "m1")
	if n, _ := d.ZCard("z"); n != 2 {
		t.Fatal(n)
	}
	// deleting the last member removes the key
	d.ZRem("z", "m2")
	d.ZRem("z", "m3")
	if ex, _ := d.Exists("z"); ex {
		t.Fatal("empty zset should not exist")
	}
}

func TestDelAnyType(t *testing.T) {
	d := open(t, t.TempDir())
	defer d.Close()
	d.Set("k", "v", 0)
	d.LPush("l", "x")
	d.SAdd("s", "x")
	for _, k := range []string{"k", "l", "s"} {
		if ok, _ := d.Del(k); !ok {
			t.Fatalf("del %s", k)
		}
		if ok, _ := d.Del(k); ok {
			t.Fatalf("second del %s", k)
		}
	}
}

func TestReopenKeepsEverything(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	d.Set("k", "v", 0)
	d.LPush("q", "a")
	d.LPush("q", "b")
	d.RPop("q")
	d.SAdd("s", "m")
	d.ZAdd("z", "m", 7)
	d.Incr("n", 41)
	d.Incr("n", 1)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d = open(t, dir)
	defer d.Close()
	if v, _, _ := d.Get("k"); v != "v" {
		t.Fatal(v)
	}
	if r, _ := d.LRange("q", 0, -1); !reflect.DeepEqual(r, []string{"b"}) {
		t.Fatal(r)
	}
	if in, _ := d.SIsMember("s", "m"); !in {
		t.Fatal()
	}
	if sc, ok, _ := d.ZScore("z", "m"); !ok || sc != 7 {
		t.Fatal()
	}
	if v, _, _ := d.Get("n"); v != "42" {
		t.Fatal(v)
	}
}

func TestCrashWithoutCloseReplaysJournal(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir, func(o *Options) { o.Sync = SyncAlways })
	defer d.Close()
	for i := 0; i < 50; i++ {
		d.LPush("q", fmt.Sprint(i))
	}
	d.Set("k", "v", 0)
	for i := 0; i < 10; i++ {
		d.RPop("q")
	}
	copyDir := crashCopy(t, dir) // no checkpoint, no Close: journal only

	r := open(t, copyDir)
	defer r.Close()
	if n, _ := r.LLen("q"); n != 40 {
		t.Fatalf("len=%d", n)
	}
	if v, _, _ := r.RPop("q"); v != "10" {
		t.Fatalf("next=%s", v)
	}
	if v, _, _ := r.Get("k"); v != "v" {
		t.Fatal(v)
	}
}

func TestTornTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir, func(o *Options) { o.Sync = SyncAlways })
	d.Set("a", "1", 0)
	d.Set("b", "2", 0)
	copyDir := crashCopy(t, dir)
	d.Close()

	// A crash mid-write: append half a frame.
	f, _ := os.OpenFile(filepath.Join(copyDir, fileName(1)), os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{0, 0, 0, 200, 1, 2, 3}) // header claims 200 bytes, then 3
	f.Close()

	r := open(t, copyDir)
	if v, _, _ := r.Get("b"); v != "2" {
		t.Fatalf("lost data before the torn frame: %q", v)
	}
	r.Set("c", "3", 0) // must append after the cleaned tail, not after the junk
	r.Close()

	r = open(t, copyDir)
	defer r.Close()
	for k, want := range map[string]string{"a": "1", "b": "2", "c": "3"} {
		if v, _, _ := r.Get(k); v != want {
			t.Fatalf("%s=%q want %q", k, v, want)
		}
	}
}

func TestBitFlipInTailFrameIsDropped(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir, func(o *Options) { o.Sync = SyncAlways })
	d.Set("a", "1", 0)
	d.Set("b", "2", 0)
	copyDir := crashCopy(t, dir)
	d.Close()

	p := filepath.Join(copyDir, fileName(1))
	b, _ := os.ReadFile(p)
	b[len(b)-3] ^= 0xFF // damage the last frame's payload
	os.WriteFile(p, b, 0o644)

	r := open(t, copyDir)
	defer r.Close()
	if v, _, _ := r.Get("a"); v != "1" {
		t.Fatal("intact record lost")
	}
	if _, ok, _ := r.Get("b"); ok {
		t.Fatal("corrupt record must not be applied")
	}
}

func TestCorruptionInOlderFileIsAnError(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir, func(o *Options) { o.MaxFileBytes = 200; o.Sync = SyncAlways })
	for i := 0; i < 20; i++ {
		d.Set(fmt.Sprintf("k%d", i), strings.Repeat("v", 30), 0)
	}
	copyDir := crashCopy(t, dir)
	d.Close()

	ids, _ := listFiles(copyDir)
	if len(ids) < 3 {
		t.Fatalf("expected rotation, files=%v", ids)
	}
	p := filepath.Join(copyDir, fileName(ids[0]))
	b, _ := os.ReadFile(p)
	b[20] ^= 0xFF
	os.WriteFile(p, b, 0o644)

	if _, err := Open(Options{Dir: copyDir, Sync: SyncNever}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
}

func TestDirectoryLock(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	defer d.Close()
	if _, err := Open(Options{Dir: dir}); err == nil {
		t.Fatal("second open of a live directory must fail")
	}
}

// The standby half of failover: a second process waits for the lock, then takes over with every write
// the first one made, whether it closed cleanly or just died.
func TestStandbyTakesOverWhenActiveReleases(t *testing.T) {
	for _, clean := range []bool{true, false} {
		dir := t.TempDir()
		active := open(t, dir)
		if err := active.Set("k", "v", 0); err != nil {
			t.Fatal(err)
		}
		waiting := make(chan struct{})
		got := make(chan *DB, 1)
		go func() {
			d, err := Open(Options{Dir: dir, LockWait: -1, OnWait: func() { close(waiting) }})
			if err != nil {
				t.Error(err)
			}
			got <- d
		}()
		select {
		case <-waiting:
		case <-time.After(3 * time.Second):
			t.Fatal("standby did not report waiting")
		}
		select {
		case <-got:
			t.Fatal("standby opened while the active node still holds the directory")
		case <-time.After(600 * time.Millisecond):
		}
		if clean {
			active.Close()
		} else {
			active.crash() // lock released, no checkpoint: like a killed process
		}
		var d *DB
		select {
		case d = <-got:
		case <-time.After(5 * time.Second):
			t.Fatal("standby did not take over")
		}
		if v, ok, _ := d.Get("k"); !ok || v != "v" {
			t.Fatalf("clean=%v: standby lost the active node's write: %q %v", clean, v, ok)
		}
		d.Close()
	}
}

func TestLockWaitTimesOut(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	defer d.Close()
	start := time.Now()
	_, err := Open(Options{Dir: dir, LockWait: 500 * time.Millisecond})
	if !errors.Is(err, ErrLocked) || time.Since(start) < 400*time.Millisecond {
		t.Fatalf("want ErrLocked after the wait, got %v after %v", err, time.Since(start))
	}
}

func TestCheckpointRotationAndGC(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir, func(o *Options) { o.MaxFileBytes = 600; o.InlineMax = 16 })
	big := strings.Repeat("x", 100) // > InlineMax: lives in the journal
	for i := 0; i < 30; i++ {
		d.Set(fmt.Sprintf("m%d", i), fmt.Sprintf("%s-%d", big, i), 0)
	}
	st, _ := d.Stats()
	if st.JournalFiles < 3 || st.Offloaded != 30 {
		t.Fatalf("stats %+v", st)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Every file still holds a live value, so nothing may be collected yet.
	if st2, _ := d.Stats(); st2.JournalFiles < st.JournalFiles {
		t.Fatalf("GC removed files with live values: %d -> %d", st.JournalFiles, st2.JournalFiles)
	}
	for i := 0; i < 30; i++ {
		if v, ok, _ := d.Get(fmt.Sprintf("m%d", i)); !ok || v != fmt.Sprintf("%s-%d", big, i) {
			t.Fatalf("m%d unreadable after checkpoint: %q", i, v)
		}
	}
	// Free all values: now the old files are garbage.
	for i := 0; i < 30; i++ {
		d.Del(fmt.Sprintf("m%d", i))
	}
	d.Set("keep", "1", 0)
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	st3, _ := d.Stats()
	if st3.JournalFiles > 2 {
		t.Fatalf("GC did not reclaim: %+v", st3)
	}
	d.Close()

	r := open(t, dir)
	defer r.Close()
	if v, _, _ := r.Get("keep"); v != "1" {
		t.Fatal(v)
	}
	if ex, _ := r.Exists("m3"); ex {
		t.Fatal("deleted key came back")
	}
}

func TestOffloadedValuesSurviveCheckpointAndRestart(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir, func(o *Options) { o.MaxFileBytes = 500; o.InlineMax = 8 })
	val := func(i int) string { return fmt.Sprintf("%s-%d", strings.Repeat("v", 80), i) }
	for i := 0; i < 20; i++ {
		d.Set(fmt.Sprintf("k%d", i), val(i), 0)
	}
	d.Checkpoint()
	for i := 20; i < 30; i++ { // tail after the checkpoint
		d.Set(fmt.Sprintf("k%d", i), val(i), 0)
	}
	d.Del("k5")
	d.Close()

	r := open(t, dir, func(o *Options) { o.InlineMax = 8 })
	defer r.Close()
	for i := 0; i < 30; i++ {
		v, ok, err := r.Get(fmt.Sprintf("k%d", i))
		if err != nil {
			t.Fatal(err)
		}
		if i == 5 {
			if ok {
				t.Fatal("k5 should be deleted")
			}
			continue
		}
		if !ok || v != val(i) {
			t.Fatalf("k%d = %q", i, v)
		}
	}
}

func TestVolatile(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	d.SetVolatile("v", "memory-only", 0)
	d.Set("d", "kept", 0)
	d.Set("over", "old-durable", 0)
	d.SetVolatile("over", "new-volatile", 0) // must not let the old durable value return
	if v, _, _ := d.Get("v"); v != "memory-only" {
		t.Fatal(v)
	}
	d.SetVolatile("vc", "0", 0)
	if n, _ := d.Incr("vc", 1); n != 1 { // stays volatile
		t.Fatal(n)
	}
	st, _ := d.Stats()
	if st.Volatile != 3 {
		t.Fatalf("volatile=%d", st.Volatile)
	}
	d.Checkpoint()
	d.Close()

	r := open(t, dir)
	defer r.Close()
	for _, k := range []string{"v", "over", "vc"} {
		if ok, _ := r.Exists(k); ok {
			t.Fatalf("volatile key %s survived restart (or durable value resurrected)", k)
		}
	}
	if v, _, _ := r.Get("d"); v != "kept" {
		t.Fatal(v)
	}
}

// A key with a TTL must come back with the same TTL semantics after replay,
// including through Incr (which preserves the expiry).
func TestExpiryAndIncrReplay(t *testing.T) {
	clk := &clock{t: time.Unix(2_000_000, 0)}
	dir := t.TempDir()
	d := open(t, dir, func(o *Options) { o.Now = clk.Now; o.Sync = SyncAlways })
	d.Set("c", "1", 10*time.Second)
	d.Incr("c", 1)
	d.Set("forever", "x", 0)
	copyDir := crashCopy(t, dir)
	d.Close()

	clk.Advance(30 * time.Second) // replay happens after the key expired
	r := open(t, copyDir, func(o *Options) { o.Now = clk.Now })
	defer r.Close()
	if _, ok, _ := r.Get("c"); ok {
		t.Fatal("expired counter resurrected by replay")
	}
	if v, ok, _ := r.Get("forever"); !ok || v != "x" {
		t.Fatal("durable key lost")
	}
}

func TestClosedDB(t *testing.T) {
	d := open(t, t.TempDir())
	d.Close()
	if err := d.Set("a", "b", 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, _, err := d.Get("a"); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal("double close must be harmless")
	}
}

// Many goroutines hammer one queue: every pushed item is popped exactly once.
func TestConcurrentQueueNoLossNoDup(t *testing.T) {
	d := open(t, t.TempDir(), func(o *Options) { o.MaxFileBytes = 4096 })
	defer d.Close()
	const producers, per = 8, 200
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if _, err := d.LPush("q", fmt.Sprintf("%d-%d", p, i)); err != nil {
					t.Error(err)
				}
			}
		}(p)
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var cw sync.WaitGroup
	done := make(chan struct{})
	for c := 0; c < 4; c++ {
		cw.Add(1)
		go func() {
			defer cw.Done()
			for {
				v, ok, _ := d.RPop("q")
				if ok {
					mu.Lock()
					seen[v]++
					mu.Unlock()
					continue
				}
				select {
				case <-done:
					return
				default:
				}
			}
		}()
	}
	wg.Wait()
	for {
		if n, _ := d.LLen("q"); n == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(done)
	cw.Wait()
	if len(seen) != producers*per {
		t.Fatalf("popped %d distinct, want %d", len(seen), producers*per)
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("%s popped %d times", k, n)
		}
	}
}

// Randomised model check: a plain-map model and the store must agree after any
// mix of operations, checkpoints, clean restarts and crash-copies.
func TestRandomisedAgainstModel(t *testing.T) {
	type model struct {
		str   map[string]string
		lists map[string][]string // index 0 = head
		sets  map[string]map[string]bool
		zs    map[string]map[string]float64
	}
	newModel := func() *model {
		return &model{map[string]string{}, map[string][]string{}, map[string]map[string]bool{}, map[string]map[string]float64{}}
	}
	check := func(d *DB, m *model, label string) {
		t.Helper()
		for k, v := range m.str {
			if got, ok, _ := d.Get(k); !ok || got != v {
				t.Fatalf("%s: str %s = %q,%v want %q", label, k, got, ok, v)
			}
		}
		st, _ := d.Stats()
		if st.Strings != len(m.str) {
			t.Fatalf("%s: %d strings, model has %d", label, st.Strings, len(m.str))
		}
		for k, l := range m.lists {
			got, _ := d.LRange(k, 0, -1)
			if len(l) == 0 {
				continue
			}
			if !reflect.DeepEqual(got, l) {
				t.Fatalf("%s: list %s = %v want %v", label, k, got, l)
			}
		}
		for k, s := range m.sets {
			if n, _ := d.SCard(k); n != len(s) {
				t.Fatalf("%s: set %s card %d want %d", label, k, n, len(s))
			}
		}
		for k, z := range m.zs {
			for mem, sc := range z {
				if got, ok, _ := d.ZScore(k, mem); !ok || got != sc {
					t.Fatalf("%s: zscore %s/%s = %v,%v want %v", label, k, mem, got, ok, sc)
				}
			}
		}
	}

	for seed := int64(1); seed <= 8; seed++ {
		rng := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		opts := func(o *Options) { o.MaxFileBytes = 1500; o.InlineMax = 24 }
		d := open(t, dir, opts)
		m := newModel()
		keys := []string{"a", "b", "c", "d"}
		for step := 0; step < 600; step++ {
			k := keys[rng.Intn(len(keys))]
			v := fmt.Sprintf("val-%d-%s", rng.Intn(50), strings.Repeat("p", rng.Intn(60)))
			switch rng.Intn(14) {
			case 0, 1:
				d.Set("s"+k, v, 0)
				m.str["s"+k] = v
			case 2:
				d.Del("s" + k)
				delete(m.str, "s"+k)
			case 3, 4:
				d.LPush("l"+k, v)
				m.lists["l"+k] = append([]string{v}, m.lists["l"+k]...)
			case 5:
				d.RPush("l"+k, v)
				m.lists["l"+k] = append(m.lists["l"+k], v)
			case 6:
				got, ok, _ := d.RPop("l" + k)
				if l := m.lists["l"+k]; len(l) > 0 {
					if !ok || got != l[len(l)-1] {
						t.Fatalf("seed %d step %d: rpop %q,%v want %q", seed, step, got, ok, l[len(l)-1])
					}
					m.lists["l"+k] = l[:len(l)-1]
				} else if ok {
					t.Fatalf("pop on empty returned %q", got)
				}
			case 7:
				d.SAdd("t"+k, v)
				if m.sets["t"+k] == nil {
					m.sets["t"+k] = map[string]bool{}
				}
				m.sets["t"+k][v] = true
			case 8:
				d.SRem("t"+k, v)
				delete(m.sets["t"+k], v)
			case 9:
				sc := float64(rng.Intn(100))
				d.ZAdd("z"+k, v, sc)
				if m.zs["z"+k] == nil {
					m.zs["z"+k] = map[string]float64{}
				}
				m.zs["z"+k][v] = sc
			case 10:
				d.ZRem("z"+k, v)
				delete(m.zs["z"+k], v)
			case 11:
				if err := d.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			case 12: // clean restart
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
				d = open(t, dir, opts)
				check(d, m, fmt.Sprintf("seed %d step %d after restart", seed, step))
			case 13: // crash: continue from a copy of the on-disk state
				cp := crashCopy(t, dir)
				d.Close()
				dir = cp
				d = open(t, dir, opts)
				check(d, m, fmt.Sprintf("seed %d step %d after crash", seed, step))
			}
		}
		check(d, m, fmt.Sprintf("seed %d final", seed))
		d.Close()
	}
}

func TestTTL(t *testing.T) {
	d := open(t, t.TempDir())
	defer d.Close()
	if _, ok, _ := d.TTL("nope"); ok {
		t.Fatal("missing key must report ok=false")
	}
	d.Set("forever", "x", 0)
	if ttl, ok, _ := d.TTL("forever"); !ok || ttl != 0 {
		t.Fatalf("no-expiry key: %v %v", ttl, ok)
	}
	d.Set("short", "x", 10*time.Second)
	ttl, ok, _ := d.TTL("short")
	if !ok || ttl <= 8*time.Second || ttl > 10*time.Second {
		t.Fatalf("ttl %v", ttl)
	}
}

// crash drops the directory lock without a checkpoint or final sync, as a killed process does.
func (d *DB) crash() {
	d.mu.Lock()
	d.closed = true
	close(d.stop)
	d.mu.Unlock()
	d.wg.Wait()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closeFiles()
	unlockDir(d.lockf)
}
