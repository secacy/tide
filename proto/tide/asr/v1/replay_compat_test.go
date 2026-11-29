package asrv1

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"testing"
)

func TestReplayFieldsPreserveLegacyWireFields(t *testing.T) {
	file := protodesc.ToFileDescriptorProto(File_proto_tide_asr_v1_asr_proto)
	var messages []*descriptorpb.DescriptorProto
	for _, m := range file.MessageType {
		if m.GetName() == "ReplayStart" || m.GetName() == "ReplayReady" || m.GetName() == "ReplayFence" {
			continue
		}
		limit := int32(100)
		if m.GetName() == "StreamingRecognizeRequest" {
			limit = 1
		}
		if m.GetName() == "StreamingRecognizeResponse" {
			limit = 5
		}
		var fields []*descriptorpb.FieldDescriptorProto
		for _, f := range m.Field {
			if f.GetNumber() <= limit {
				fields = append(fields, f)
			}
		}
		m.Field = fields
		messages = append(messages, m)
	}
	file.MessageType = messages
	old, err := protodesc.NewFile(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, message := range []proto.Message{
		&StreamingRecognizeRequest{Data: []byte{0, 1}},
		&StreamingRecognizeRequest{Start: &ReplayStart{Profile: "p", BaseOffset: 16, SegmentBytes: 16}},
		&StreamingRecognizeResponse{SegmentId: "2", Text: "hello", Revision: 3, InputAnchor: &ResultInputAnchor{EndOffset: 20, Origin: ResultInputAnchor_AUDIO_CHUNK}},
		&StreamingRecognizeResponse{Ready: &ReplayReady{Profile: "p"}},
	} {
		wire, e := proto.Marshal(message)
		if e != nil {
			t.Fatal(e)
		}
		legacy := dynamicpb.NewMessage(old.Messages().ByName(message.ProtoReflect().Descriptor().Name()))
		if e = proto.Unmarshal(wire, legacy); e != nil {
			t.Fatal(e)
		}
		round, e := proto.Marshal(legacy)
		if e != nil {
			t.Fatal(e)
		}
		current := message.ProtoReflect().Type().New().Interface()
		if e = proto.Unmarshal(round, current); e != nil || !proto.Equal(message, current) {
			t.Fatal("unknown replay fields lost", e, current)
		}
	}
}
