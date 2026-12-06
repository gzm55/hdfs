package rpc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"

	hadoop "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_common"
	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestReadRPCPacketBoundsAndSizeLimits(t *testing.T) {
	// Malformed packet where msgLength == len(packet) before advancing past the
	// varint byte: used to panic with slice bounds out of range.
	var frame bytes.Buffer
	binary.Write(&frame, binary.BigEndian, uint32(5))
	frame.Write([]byte{0x05, 0, 0, 0, 0})

	err := readRPCPacket(&frame, &hadoop.RpcResponseHeaderProto{})
	assert.ErrorIs(t, err, errInvalidResponse)

	// Zero-length packet must be rejected rather than parsed as an empty header.
	frame.Reset()
	binary.Write(&frame, binary.BigEndian, uint32(0))
	err = readRPCPacket(&frame, &hadoop.RpcResponseHeaderProto{})
	assert.ErrorIs(t, err, errInvalidResponse)

	// Oversized packet length (e.g. HTTP "HTTP" = 1.2 GiB) must be rejected
	// before allocating.
	frame.Reset()
	frame.WriteString("HTTP")
	err = readRPCPacket(&frame, &hadoop.RpcResponseHeaderProto{})
	assert.ErrorIs(t, err, errInvalidResponse)
}

func TestMakeAndReadRPCPacketRoundTrip(t *testing.T) {
	rrh := newRPCRequestHeader(42, []byte("client-123456789"))
	rh := newRequestHeader("getFileInfo")
	req := &hdfs.GetFileInfoRequestProto{Src: proto.String("/test/path")}

	pkt, err := makeRPCPacket(rrh, rh, req)
	require.NoError(t, err)

	var outRRH hadoop.RpcRequestHeaderProto
	var outRH hadoop.RequestHeaderProto
	var outReq hdfs.GetFileInfoRequestProto
	require.NoError(t, readRPCPacket(bytes.NewReader(pkt), &outRRH, &outRH, &outReq))
	assert.Equal(t, int32(42), outRRH.GetCallId())
	assert.Equal(t, "getFileInfo", outRH.GetMethodName())
	assert.Equal(t, "/test/path", outReq.GetSrc())

	// Also verify zero-copy slice parser.
	var outRRH2 hadoop.RpcRequestHeaderProto
	var outRH2 hadoop.RequestHeaderProto
	var outReq2 hdfs.GetFileInfoRequestProto
	require.NoError(t, readRPCPacketFromSlice(pkt, &outRRH2, &outRH2, &outReq2))
	assert.Equal(t, "/test/path", outReq2.GetSrc())
}

func TestNamenodeConnectionDoubleCloseAndExecuteAfterClose(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(io.Discard, c)
			}(conn)
		}
	}()

	c, err := NewNamenodeConnection(NamenodeConnectionOptions{
		Addresses: []string{ln.Addr().String()},
		User:      "test",
	})
	require.NoError(t, err)

	// Calling Close twice must not panic.
	assert.NoError(t, c.Close())
	assert.NoError(t, c.Close())

	// Execute after Close must fail with io.ErrClosedPipe without re-dialing.
	err = c.Execute("getFileInfo", &hdfs.GetFileInfoRequestProto{Src: proto.String("/")}, &hdfs.GetFileInfoResponseProto{})
	assert.True(t, errors.Is(err, io.ErrClosedPipe))
}

func TestIdempotentRetryOnStaleIdleConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	var connCount atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			n := connCount.Add(1)
			go func(c net.Conn, id int32) {
				defer c.Close()
				// Consume "hrpc" + version + service + auth (7 bytes) and handshake packet.
				var hdr [7]byte
				if _, err := io.ReadFull(c, hdr[:]); err != nil {
					return
				}
				var rrh hadoop.RpcRequestHeaderProto
				var cc hadoop.IpcConnectionContextProto
				if err := readRPCPacket(c, &rrh, &cc); err != nil {
					return
				}

				// First connection simulates an idle-reaped socket: close right
				// after handshake before answering the first RPC.
				if id == 1 {
					return
				}

				// Second connection answers getFileInfo normally.
				var reqHdr hadoop.RpcRequestHeaderProto
				var reqMethod hadoop.RequestHeaderProto
				var req hdfs.GetFileInfoRequestProto
				if err := readRPCPacket(c, &reqHdr, &reqMethod, &req); err != nil {
					return
				}

				respHdr := &hadoop.RpcResponseHeaderProto{
					CallId: proto.Uint32(uint32(reqHdr.GetCallId())),
					Status: hadoop.RpcResponseHeaderProto_SUCCESS.Enum(),
				}
				resp := &hdfs.GetFileInfoResponseProto{}
				pkt, err := makeRPCPacket(respHdr, resp)
				if err != nil {
					return
				}
				_, _ = c.Write(pkt)
			}(conn, n)
		}
	}()

	c, err := NewNamenodeConnection(NamenodeConnectionOptions{
		Addresses: []string{ln.Addr().String()},
		User:      "test",
	})
	require.NoError(t, err)
	defer c.Close()

	// Previously, dropping an idle connection on a single-namenode cluster
	// immediately applied the 5s backoff and failed the retry. Now it must
	// reconnect and succeed immediately.
	resp := &hdfs.GetFileInfoResponseProto{}
	err = c.Execute("getFileInfo", &hdfs.GetFileInfoRequestProto{Src: proto.String("/")}, resp)
	require.NoError(t, err)
	assert.Equal(t, int32(2), connCount.Load())
}
