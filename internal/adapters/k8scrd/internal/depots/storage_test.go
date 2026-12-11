// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package depots_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/depots"
)

// jobWith returns a drain Job with the given conditions true.
func jobWith(conditions ...batchv1.JobConditionType) *batchv1.Job {
	job := &batchv1.Job{}
	for _, c := range conditions {
		job.Status.Conditions = append(job.Status.Conditions,
			batchv1.JobCondition{Type: c, Status: corev1.ConditionTrue})
	}
	return job
}

func TestVolumeStepFor(t *testing.T) {
	t.Parallel()

	running := jobWith()
	cases := []struct {
		name     string
		deleting bool
		owned    bool
		discard  bool
		job      *batchv1.Job
		want     depots.VolumeStep
	}{
		{name: "an instance runs with it", owned: true, want: depots.VolumeKeep},
		{
			name:  "an instance runs with it and its drain Job finished, kept for the logs",
			owned: true, job: jobWith(batchv1.JobComplete), want: depots.VolumeKeep,
		},
		{name: "scaled up again while it drains", owned: true, job: running, want: depots.VolumeReturn},
		{
			name:    "an instance runs with it, discard is for the others",
			owned:   true,
			discard: true,
			want:    depots.VolumeKeep,
		},
		{name: "no instance", want: depots.VolumeDrain},
		{name: "no instance, the Depot discards", discard: true, want: depots.VolumeDiscard},
		{name: "the Depot is deleted", deleting: true, owned: true, job: running, want: depots.VolumeDrain},
		{
			name:     "the Depot is deleted and discards",
			deleting: true,
			owned:    true,
			discard:  true,
			want:     depots.VolumeDiscard,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, depots.VolumeStepFor(tc.deleting, tc.owned, tc.discard, tc.job))
		})
	}
}

func TestDrainStepFor(t *testing.T) {
	t.Parallel()

	const deadline = time.Hour
	cases := []struct {
		name string
		gone bool
		job  *batchv1.Job
		age  time.Duration
		want depots.DrainStep
	}{
		{name: "the instance still runs", job: nil, want: depots.DrainWaitForInstance},
		{
			name: "the instance still runs, its Job is done",
			job:  jobWith(batchv1.JobComplete),
			want: depots.DrainWaitForInstance,
		},
		{name: "no Job yet", gone: true, want: depots.DrainStart},
		{name: "the Job runs", gone: true, job: jobWith(), age: time.Minute, want: depots.DrainRunning},
		{
			name: "the Job is done",
			gone: true,
			job:  jobWith(batchv1.JobComplete),
			age:  time.Minute,
			want: depots.DrainDone,
		},
		{
			name: "the Job is done after the deadline",
			gone: true, job: jobWith(batchv1.JobComplete), age: 2 * deadline, want: depots.DrainDone,
		},
		{
			name: "the Job failed",
			gone: true,
			job:  jobWith(batchv1.JobFailed),
			age:  time.Minute,
			want: depots.DrainFailed,
		},
		{name: "the Job runs past the deadline", gone: true, job: jobWith(), age: deadline, want: depots.DrainExpired},
		{
			name: "the Job failed and the deadline passed",
			gone: true, job: jobWith(batchv1.JobFailed), age: deadline, want: depots.DrainExpired,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, depots.DrainStepFor(tc.gone, tc.job, tc.age, deadline))
		})
	}
}
