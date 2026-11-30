package mediacontracts

import "testing"

func TestMediaContractVectors(t *testing.T) {
	report := CheckVectors("testdata/vectors")
	for _, failure := range report.Failures {
		t.Error(failure)
	}
	t.Log(report.Summary())
}
