package main

import (
	"reflect"
	"testing"

	"github.com/IBM/sarama"
)

func TestParseHeaders(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    []sarama.RecordHeader
		wantErr bool
	}{
		{
			name:  "simple",
			input: "foo:bar",
			want: []sarama.RecordHeader{
				{Key: []byte("foo"), Value: []byte("bar")},
			},
		},
		{
			name:  "value with colons",
			input: "ts:12:30:00,url:https://example.com:8080/path",
			want: []sarama.RecordHeader{
				{Key: []byte("ts"), Value: []byte("12:30:00")},
				{Key: []byte("url"), Value: []byte("https://example.com:8080/path")},
			},
		},
		{
			name:    "missing colon",
			input:   "foo",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseHeaders(tt.input)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseHeaders(%q) expected error, got nil", tt.input)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseHeaders(%q) unexpected error: %v", tt.input, err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseHeaders(%q) = %+v, want %+v", tt.input, got, tt.want)
			}
		})
	}
}
