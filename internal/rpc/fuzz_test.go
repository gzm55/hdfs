package rpc

import (
	"testing"

	hadoop "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_common"
	"google.golang.org/protobuf/proto"
)

func FuzzReadRPCPacketFromSlice(f *testing.F) {
	if pkt, err := makeRPCPacket(
		&hadoop.RpcResponseHeaderProto{
			CallId: proto.Uint32(1),
			Status: hadoop.RpcResponseHeaderProto_SUCCESS.Enum(),
		},
		&hadoop.RpcSaslProto{
			State: hadoop.RpcSaslProto_SUCCESS.Enum(),
		},
	); err == nil {
		f.Add(pkt)
	}
	f.Add([]byte{})
	f.Add([]byte{0x00, 0x00, 0x00, 0x00})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{0x00, 0x00, 0x00, 0x01, 0x80})
	f.Add([]byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x00})

	f.Fuzz(func(t *testing.T, data []byte) {
		rrh := &hadoop.RpcResponseHeaderProto{}
		saslResp := &hadoop.RpcSaslProto{}
		_ = readRPCPacketFromSlice(data, rrh, saslResp)

		rrh2 := &hadoop.RpcResponseHeaderProto{}
		saslResp2 := &hadoop.RpcSaslProto{}
		_ = unmarshalRPCPacket(data, rrh2, saslResp2)
	})
}
