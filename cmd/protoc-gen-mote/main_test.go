package main

import (
	_ "embed"
	"strings"
	"testing"

	pb "github.com/mimis-s/mote/cmd/protoc-gen-mote/testdata/bagpb"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

//go:embed testdata/bagpb/bag_mote.pb.go
var example string

func request() *pluginpb.CodeGeneratorRequest {
	return &pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{"bag.proto"},
		Parameter:      proto.String("module=github.com/mimis-s/mote"),
		ProtoFile:      []*descriptorpb.FileDescriptorProto{protodesc.ToFileDescriptorProto(pb.File_bag_proto)},
	}
}

func runGenerator(t *testing.T, req *pluginpb.CodeGeneratorRequest) *pluginpb.CodeGeneratorResponse {
	t.Helper()
	gen, err := protogen.Options{}.New(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := generate(gen); err != nil {
		gen.Error(err)
	}
	return gen.Response()
}

func TestGenerateExample(t *testing.T) {
	resp := runGenerator(t, request())
	if resp.GetError() != "" || len(resp.File) != 1 || resp.File[0].GetName() != "cmd/protoc-gen-mote/testdata/bagpb/bag_mote.pb.go" {
		t.Fatal(resp.GetError(), len(resp.File))
	}
	if resp.File[0].GetContent() != strings.ReplaceAll(example, "\r\n", "\n") {
		t.Fatal("生成结果已变更，请重新生成示例并核对差异")
	}
	if resp.GetSupportedFeatures()&uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL) == 0 {
		t.Fatal("未声明支持 proto3 optional")
	}
}

// 只生成点名的服务文件。导入的服务及只有消息的文件都不应产生额外输出。
func TestGenerateSelectedFiles(t *testing.T) {
	req := request()
	req.Parameter = proto.String("paths=source_relative")
	req.FileToGenerate = []string{"world/map.proto", "data.proto"}
	base := req.ProtoFile[0]
	service := func(name string) *descriptorpb.ServiceDescriptorProto {
		s := proto.Clone(base.Service[0]).(*descriptorpb.ServiceDescriptorProto)
		s.Name = proto.String(name)
		m := proto.Clone(s.Method[0]).(*descriptorpb.MethodDescriptorProto)
		m.Name = proto.String("GetCount")
		s.Method = append(s.Method, m)
		return s
	}
	f := &descriptorpb.FileDescriptorProto{
		Name: proto.String("world/map.proto"), Package: proto.String("world"), Syntax: proto.String("proto3"),
		Options:    &descriptorpb.FileOptions{GoPackage: proto.String("example.com/game/world")},
		Dependency: []string{"bag.proto"}, Service: []*descriptorpb.ServiceDescriptorProto{service("Map"), service("Actor")},
	}
	req.ProtoFile = append(req.ProtoFile, f, &descriptorpb.FileDescriptorProto{Name: proto.String("data.proto"), Package: f.Package, Syntax: f.Syntax, Options: f.Options})
	resp := runGenerator(t, req)
	if resp.GetError() != "" || len(resp.File) != 1 || resp.File[0].GetName() != "world/map_mote.pb.go" {
		t.Fatal(resp.GetError(), len(resp.File))
	}
	src := resp.File[0].GetContent()
	if strings.Contains(src, "WithRoute") {
		t.Fatal("业务引用不应暴露选址接口")
	}
	for _, want := range []string{"type MapRef struct", "type ActorRef struct", "*bagpb.ConsumeRequest", "*bagpb.ConsumeResponse", "Map_GetCount_FullMethodName", "NewMapClient(conn).GetCount", "UnimplementedMapServer", "func MapFactory[", "&Map_ServiceDesc, NewMapActorServer"} {
		if !strings.Contains(src, want) {
			t.Errorf("缺少 %s", want)
		}
	}
}

func TestGenerateInvalidServices(t *testing.T) {
	for _, name := range []string{"clientStream", "serverStream", "Ref", "TypedRef", "sameRef", "message", "enum", "empty"} {
		t.Run(name, func(t *testing.T) {
			req := request()
			f := req.ProtoFile[0]
			s := f.Service[0]
			m := s.Method[0]
			switch name {
			case "clientStream":
				m.ClientStreaming = proto.Bool(true)
			case "serverStream":
				m.ServerStreaming = proto.Bool(true)
			case "sameRef":
				other := proto.Clone(s).(*descriptorpb.ServiceDescriptorProto)
				other.Name = proto.String("Bag")
				f.Service = append(f.Service, other)
			case "empty":
				s.Method = nil
			case "message":
				f.MessageType = append(f.MessageType, &descriptorpb.DescriptorProto{Name: proto.String("BagHandler")})
			case "enum":
				f.EnumType = []*descriptorpb.EnumDescriptorProto{{Name: proto.String("BagKind"), Value: []*descriptorpb.EnumValueDescriptorProto{{Name: proto.String("NONE"), Number: proto.Int32(0)}}}}
			default:
				other := proto.Clone(m).(*descriptorpb.MethodDescriptorProto)
				other.Name = proto.String(name)
				s.Method = append(s.Method, other)
			}
			resp := runGenerator(t, req)
			if !strings.Contains(resp.GetError(), "example.v1.Bag") || len(resp.File) != 0 {
				t.Fatalf("未拒绝无效声明 %q", resp.GetError())
			}
		})
	}
}
