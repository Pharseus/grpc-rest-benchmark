package prediction_test

import (
	"testing"
	pb "gateway/proto/prediction"
)

func TestDiagnosticTimingFields(t *testing.T) {
	timing := &pb.DiagnosticTiming{
		PreprocessingMs:              10.5,
		InferenceMs:                  50.2,
		TotalMs:                      65.0,
		AdapterInputMaterializationMs: 2.1,
		QueueWaitMs:                  1.2,
		HandlerProcessingMs:          67.1,
	}

	if timing.GetPreprocessingMs() != 10.5 {
		t.Errorf("expected 10.5, got %f", timing.GetPreprocessingMs())
	}
	if timing.GetInferenceMs() != 50.2 {
		t.Errorf("expected 50.2, got %f", timing.GetInferenceMs())
	}
	if timing.GetTotalMs() != 65.0 {
		t.Errorf("expected 65.0, got %f", timing.GetTotalMs())
	}
	if timing.GetAdapterInputMaterializationMs() != 2.1 {
		t.Errorf("expected 2.1, got %f", timing.GetAdapterInputMaterializationMs())
	}
	if timing.GetQueueWaitMs() != 1.2 {
		t.Errorf("expected 1.2, got %f", timing.GetQueueWaitMs())
	}
	if timing.GetHandlerProcessingMs() != 67.1 {
		t.Errorf("expected 67.1, got %f", timing.GetHandlerProcessingMs())
	}
}

