package transfer

import (
	"bytes"
	"encoding/binary"
	"testing"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
)

func FuzzDigestMD5Decode(f *testing.F) {
	f.Add([]byte{})
	f.Add(make([]byte, minSaslFrameLen-1))
	f.Add(make([]byte, minSaslFrameLen))
	f.Add([]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00})
	f.Add(bytes.Repeat([]byte{0xaa}, 64))

	kic, kis := generateIntegrityKeys("fuzz-a1-material")
	kcc, kcs := generatePrivacyKeys("fuzz-a1-material", "rc4")

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64*1024 {
			return
		}

		// Integrity decode operates on a copy since privacy decode decrypts in place.
		intConn := newDigestMD5IntegrityConn(nil, kic, kis)
		intBuf := append([]byte(nil), data...)
		_, _ = intConn.decode(intBuf)

		privConn := newDigestMD5PrivacyConn(nil, kic, kis, kcc, kcs)
		privBuf := append([]byte(nil), data...)
		_, _ = privConn.decode(privBuf)
	})
}

func FuzzReadPrefixedMessage(f *testing.F) {
	if msg, err := makePrefixedMessage(&hdfs.BlockOpResponseProto{
		Status: hdfs.Status_SUCCESS.Enum(),
	}); err == nil {
		f.Add(msg)
	}
	f.Add([]byte{})
	f.Add([]byte{0x00})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02})
	f.Add([]byte{0x05, 0x01, 0x02})

	f.Fuzz(func(t *testing.T, data []byte) {
		// Skip inputs whose varint header claims a large unbacked allocation
		// (up to 64 MiB) so fuzzing stays fast without exhausting memory.
		if sz, n := binary.Uvarint(data); n > 0 && sz > 64*1024 && sz <= 64<<20 {
			return
		}

		resp := &hdfs.BlockOpResponseProto{}
		_ = readPrefixedMessage(bytes.NewReader(data), resp)
	})
}
