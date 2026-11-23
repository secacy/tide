package asrv1

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// Rebuild the earlier descriptor to verify real protobuf wire compatibility
// rather than assuming that a generated Go struct roundtrip proves it.
func TestInputAnchorLegacyReaderCompatibility(t *testing.T) {
	file := protodesc.ToFileDescriptorProto(File_proto_tide_asr_v1_asr_proto)
	var messages []*descriptorpb.DescriptorProto
	for _, message := range file.MessageType {
		if message.GetName() == "ResultInputAnchor" {
			continue
		}
		if message.GetName() == "StreamingRecognizeResponse" {
			var fields []*descriptorpb.FieldDescriptorProto
			for _, field := range message.Field {
				if field.GetNumber() != 5 {
					fields = append(fields, field)
				}
			}
			message.Field = fields
		}
		messages = append(messages, message)
	}
	file.MessageType = messages
	legacy, err := protodesc.NewFile(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	descriptor := legacy.Messages().ByName("StreamingRecognizeResponse")
	for _, anchor := range []*ResultInputAnchor{nil, {EndOffset: 35200, Origin: ResultInputAnchor_AUDIO_CHUNK}} {
		response := &StreamingRecognizeResponse{SegmentId: "1", Text: "你好", InputAnchor: anchor}
		wire, err := proto.Marshal(response)
		if err != nil {
			t.Fatal(err)
		}
		old := dynamicpb.NewMessage(descriptor)
		if err := proto.Unmarshal(wire, old); err != nil {
			t.Fatal(err)
		}
		if old.Get(descriptor.Fields().ByName("text")).String() != "你好" ||
			old.Get(descriptor.Fields().ByName("segment_id")).String() != "1" {
			t.Fatal("legacy fields changed")
		}
		// Preserved unknown fields also survive a relay through an older reader.
		relayed, err := proto.Marshal(old)
		if err != nil {
			t.Fatal(err)
		}
		var restored StreamingRecognizeResponse
		if err := proto.Unmarshal(relayed, &restored); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(response, &restored) {
			t.Fatal("optional anchor was corrupted")
		}
		if anchor == nil && restored.ProtoReflect().Has(restored.ProtoReflect().Descriptor().Fields().ByNumber(protoreflect.FieldNumber(5))) {
			t.Fatal("absent metadata gained presence")
		}
	}
}
