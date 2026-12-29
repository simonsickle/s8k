package dcte

import (
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func cm(name string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: "u-" + "1"}, Data: map[string]string{"n": "0"}}
}

func TestSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err == nil {
		t.Fatal("two stores on one directory; that is a quorum, and we do not do those")
	}
	if _, err := Create(s, cm("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := Update(s, "default", "a", func(c *corev1.ConfigMap) error { c.Data["n"] = "1"; return nil }); err != nil {
		t.Fatal(err)
	}
	rv := s.ResourceVersion()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, ok := Get[*corev1.ConfigMap](s, "default", "a")
	if !ok || c.Data["n"] != "1" {
		t.Fatalf("after restart: %v %v", ok, c)
	}
	if s.ResourceVersion() < rv {
		t.Errorf("resource version went from %d back to %d", rv, s.ResourceVersion())
	}
}

func TestUpdateDoesNotTouchOldCopies(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := Create(s, cm("a")); err != nil {
		t.Fatal(err)
	}
	old, _ := Get[*corev1.ConfigMap](s, "default", "a")
	oops := errors.New("oops")
	if _, err := Update(s, "default", "a", func(c *corev1.ConfigMap) error { c.Data["n"] = "bad"; return oops }); !errors.Is(err, oops) {
		t.Fatalf("err = %v", err)
	}
	if now, _ := Get[*corev1.ConfigMap](s, "default", "a"); now.Data["n"] != "0" {
		t.Errorf("a failed update was stored: %v", now.Data)
	}
	if _, err := Update(s, "default", "a", func(c *corev1.ConfigMap) error { c.Data["n"] = "1"; return nil }); err != nil {
		t.Fatal(err)
	}
	if old.Data["n"] != "0" {
		t.Error("an object handed out earlier changed")
	}
	rv := s.ResourceVersion()
	Update(s, "default", "a", func(*corev1.ConfigMap) error { return ErrNoChange })
	if s.ResourceVersion() != rv {
		t.Error("doing nothing counted as a change")
	}
}
