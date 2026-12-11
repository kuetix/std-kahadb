package transitions

import (
	"reflect"
	"testing"
)


func TestResultShapes(t *testing.T) {
	t.Setenv("KAHADB_DIR", t.TempDir())
	t.Setenv("KAHADB_SYNC", "never")
	defer Shutdown()

	get := func(k string) map[string]interface{} {
		r := (&kvTransitions{}).Get(k)
		if r.Error != nil {
			t.Fatal(r.Error)
		}
		return r.Response.(map[string]interface{})
	}
	if g := get("nope"); g["found"] != false {
		t.Fatalf("missing key must answer found=false, got %v", g)
	}
	(&kvTransitions{}).Set("k", "v", 0)
	if g := get("k"); g["found"] != true || g["value"] != "v" {
		t.Fatal(g)
	}
	if r := (&kvTransitions{}).Incr("c"); r.Response.(map[string]interface{})["value"] != int64(1) {
		t.Fatal(r.Response)
	}

	l := &listTransitions{}
	if r := l.RPop("q"); r.Error != nil || r.Response.(map[string]interface{})["found"] != false {
		t.Fatalf("empty pop must not fail: %+v", r)
	}
	l.LPush("q", "a")
	l.LPush("q", "b")
	if r := l.RPop("q"); r.Response.(map[string]interface{})["value"] != "a" {
		t.Fatal(r.Response)
	}
	if r := l.LRange("q", 0, -1); !reflect.DeepEqual(r.Response, []string{"b"}) {
		t.Fatalf("LRange must answer the plain slice, got %#v", r.Response)
	}
	if r := l.LLen("q"); r.Response.(map[string]interface{})["length"] != 1 {
		t.Fatal(r.Response)
	}

	s := &setTransitions{}
	s.SAdd("s", "x")
	if r := s.SMembers("s"); !reflect.DeepEqual(r.Response, []string{"x"}) {
		t.Fatalf("%#v", r.Response)
	}
	if r := s.SCard("s"); r.Response.(map[string]interface{})["count"] != 1 {
		t.Fatal(r.Response)
	}

	z := &zsetTransitions{}
	if r := z.ZScore("z", "m"); r.Error != nil || r.Response.(map[string]interface{})["found"] != false {
		t.Fatalf("missing score must not fail: %+v", r)
	}
	z.ZAdd("z", "m", 3)
	if r := z.ZRange("z", 0, -1); !reflect.DeepEqual(r.Response, []string{"m"}) {
		t.Fatalf("%#v", r.Response)
	}

	if r := (&dbTransitions{}).Stats(); r.Error != nil || r.Response.(map[string]interface{})["strings"] != 2 {
		t.Fatalf("%+v", r)
	}
}
