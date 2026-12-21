package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ipni/dhstore"
)

func TestHandleErrorMatchesWrappedClientErrors(t *testing.T) {
	s := &Server{}
	cases := []struct {
		name string
		err  error
	}{
		{"wrapped ErrUnsupportedMulticodecCode", fmt.Errorf("lookup: %w", dhstore.ErrUnsupportedMulticodecCode{Code: 0x99})},
		{"wrapped ErrMultihashDecode", fmt.Errorf("lookup: %w", dhstore.ErrMultihashDecode{})},
		{"wrapped ErrInvalidHashedValueKey", fmt.Errorf("metadata: %w", dhstore.ErrInvalidHashedValueKey{})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			s.handleError(rec, tc.err)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 Bad Request for %s, got %d", tc.name, rec.Code)
			}
		})
	}
}
