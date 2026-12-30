package rellortnoc

import (
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestIndexesRoundTrip(t *testing.T) {
	for _, s := range []string{"", "0", "0-2", "1,3-5,9"} {
		if got := formatIndexes(parseIndexes(s)); got != s {
			t.Errorf("%q became %q", s, got)
		}
	}
}

func TestMissedRun(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	deadline := int64(60)
	lisbon := "Europe/Lisbon"
	for _, c := range []struct {
		name          string
		sched         string
		zone          *string
		deadline      *int64
		created, last string
		now, want     string
	}{
		{"not yet", "0 * * * *", nil, nil, "2026-01-01T10:10:00Z", "", "2026-01-01T10:59:59Z", ""},
		{"due", "0 * * * *", nil, nil, "2026-01-01T10:10:00Z", "", "2026-01-01T11:00:00Z", "2026-01-01T11:00:00Z"},
		{"already ran", "0 * * * *", nil, nil, "2026-01-01T10:10:00Z", "2026-01-01T11:00:00Z", "2026-01-01T11:30:00Z", ""},
		{"was off all day: once is enough", "0 * * * *", nil, nil, "2026-01-01T10:10:00Z", "", "2026-01-01T23:30:00Z", "2026-01-01T23:00:00Z"},
		{"too late", "0 * * * *", nil, &deadline, "2026-01-01T10:10:00Z", "", "2026-01-01T11:30:00Z", ""},
		{"summer time", "0 9 * * *", &lisbon, nil, "2026-07-01T00:00:00Z", "", "2026-07-01T08:30:00Z", "2026-07-01T08:00:00Z"},
	} {
		cj := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(at(c.created))},
			Spec: batchv1.CronJobSpec{Schedule: c.sched, TimeZone: c.zone, StartingDeadlineSeconds: c.deadline}}
		if c.last != "" {
			l := metav1.NewTime(at(c.last))
			cj.Status.LastScheduleTime = &l
		}
		got, ok := missedRun(cj, at(c.now))
		if ok != (c.want != "") || ok && !got.Equal(at(c.want)) {
			t.Errorf("%s: got %v %v, want %q", c.name, got, ok, c.want)
		}
	}
}
