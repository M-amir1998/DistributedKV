package refmodel_test

import (
	"testing"

	"github.com/M-amir1998/DistributedKV/internal/refmodel"
	"github.com/M-amir1998/DistributedKV/internal/storage"
	"github.com/M-amir1998/DistributedKV/internal/storage/storagetest"
)

func TestReferenceModelConformance(t *testing.T) {
	storagetest.RunConformance(t, storagetest.Factory{
		Open: func(*testing.T) storage.Store { return refmodel.New() },
	})
}

func TestReferenceModelDifferentialSelfCheck(t *testing.T) {
	// The model compared against itself must always agree; this validates the
	// differential harness (key generator, batch collapsing, comparisons).
	storagetest.RunDifferential(t, refmodel.New(), storagetest.Workload{Seed: 1, Ops: 2000, KeySpace: 50, MaxValue: 16})
}
