package transfer

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rc4"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"net"
	"testing"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func buildReadPacket(t *testing.T, offset int64, seqno int64, last bool, data []byte, tab *crc32.Table, chunkSize int) []byte {
	t.Helper()
	numChunks := 0
	if len(data) > 0 {
		numChunks = (len(data) + chunkSize - 1) / chunkSize
	}
	checksums := make([]byte, numChunks*4)
	for i := 0; i < numChunks; i++ {
		start := i * chunkSize
		end := start + chunkSize
		if end > len(data) {
			end = len(data)
		}
		binary.BigEndian.PutUint32(checksums[i*4:], crc32.Checksum(data[start:end], tab))
	}

	hdr := &hdfs.PacketHeaderProto{
		OffsetInBlock:     proto.Int64(offset),
		Seqno:             proto.Int64(seqno),
		LastPacketInBlock: proto.Bool(last),
		DataLen:           proto.Int32(int32(len(data))),
	}
	hdrBytes, err := proto.Marshal(hdr)
	require.NoError(t, err)

	totalLen := len(data) + len(checksums) + 4
	var out bytes.Buffer
	binary.Write(&out, binary.BigEndian, uint32(totalLen))
	binary.Write(&out, binary.BigEndian, uint16(len(hdrBytes)))
	out.Write(hdrBytes)
	out.Write(checksums)
	out.Write(data)
	return out.Bytes()
}

func TestBlockReadStreamSmallReadsDoNotTruncateFinalChunk(t *testing.T) {
	tab := crc32.MakeTable(crc32.Castagnoli)
	payload := bytes.Repeat([]byte("0123456789abcdef"), 40) // 640 bytes (> 512 chunkSize)

	for _, separateEmptyLast := range []bool{false, true} {
		var wire bytes.Buffer
		if separateEmptyLast {
			wire.Write(buildReadPacket(t, 0, 1, false, payload, tab, 512))
			wire.Write(buildReadPacket(t, int64(len(payload)), 2, true, nil, tab, 512))
		} else {
			wire.Write(buildReadPacket(t, 0, 1, true, payload, tab, 512))
		}

		stream := newBlockReadStream(&wire, 512, tab, 4)

		// Read 37 bytes at a time (< chunkSize) to exercise buffered small reads
		// across the final chunk of the packet.
		var got []byte
		buf := make([]byte, 37)
		for {
			n, err := stream.Read(buf)
			got = append(got, buf[:n]...)
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
		}

		assert.Equal(t, payload, got)
	}
}

func TestBlockReadStreamDoesNotReturnUnverifiedBytesOnIOError(t *testing.T) {
	tab := crc32.MakeTable(crc32.Castagnoli)
	payload := bytes.Repeat([]byte("A"), 1024)
	pkt := buildReadPacket(t, 0, 1, true, payload, tab, 512)
	// Truncate mid-data so io.ReadFull fails after reading partial bytes.
	truncated := pkt[:len(pkt)-100]

	stream := newBlockReadStream(bytes.NewReader(truncated), 512, tab, 4)
	buf := make([]byte, 1024)
	n, err := stream.Read(buf)
	assert.Error(t, err)
	assert.Equal(t, 0, n, "must not return unverified bytes on mid-packet I/O error")
}

func TestBlockWriteStreamMakePacketDoesNotAliasBuffer(t *testing.T) {
	s := &blockWriteStream{
		seqno: 1,
	}

	first := bytes.Repeat([]byte{0x11}, outboundPacketSize)
	second := bytes.Repeat([]byte{0x22}, outboundPacketSize)

	s.buf.Write(first)
	p1 := s.makePacket()
	s.offset += int64(len(p1.data))
	s.seqno++

	// Writing a second full packet resets and reuses s.buf's backing array;
	// p1.data must still retain 0x11 bytes matching p1.checksums.
	s.buf.Write(second)
	p2 := s.makePacket()

	assert.Equal(t, first, p1.data)
	assert.Equal(t, second, p2.data)
}

type failWriteConn struct {
	net.Conn
}

func (f failWriteConn) Write([]byte) (int, error) {
	return 0, errors.New("injected write failure")
}

func TestBlockWriteStreamFinishDoesNotHangOnWriteError(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	s := newBlockWriteStream(failWriteConn{client}, 0)
	_, err := s.Write([]byte("hello"))
	require.NoError(t, err) // buffered (< 64 KiB)

	done := make(chan error, 1)
	go func() {
		done <- s.finish()
	}()

	select {
	case err := <-done:
		assert.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("finish() hung after writePacket failure")
	}
}

func TestDigestMD5WriteReturnsPayloadLengthAndRejectsShortFrames(t *testing.T) {
	key := []byte("0123456789abcdef")

	t.Run("integrity", func(t *testing.T) {
		server, client := net.Pipe()
		defer server.Close()
		defer client.Close()

		ic := newDigestMD5IntegrityConn(client, key, key)
		srv := newDigestMD5IntegrityConn(server, key, key)

		payload := []byte("hello world")
		go func() {
			n, err := ic.Write(payload)
			assert.NoError(t, err)
			assert.Equal(t, len(payload), n, "Write must return len(payload), not wrapped frame length")
		}()

		buf := make([]byte, 64)
		n, err := srv.Read(buf)
		require.NoError(t, err)
		assert.Equal(t, payload, buf[:n])

		// Short frame (4..15 bytes) must return error, not panic.
		_, err = srv.decode([]byte{1, 2, 3, 4, 5})
		assert.Error(t, err)
	})

	t.Run("privacy", func(t *testing.T) {
		server, client := net.Pipe()
		defer server.Close()
		defer client.Close()

		pc := newDigestMD5PrivacyConn(client, key, key, key, key)
		srv := newDigestMD5PrivacyConn(server, key, key, key, key)

		payload := []byte("secret payload")
		go func() {
			n, err := pc.Write(payload)
			assert.NoError(t, err)
			assert.Equal(t, len(payload), n, "Write must return len(payload), not wrapped frame length")
		}()

		buf := make([]byte, 64)
		n, err := srv.Read(buf)
		require.NoError(t, err)
		assert.Equal(t, payload, buf[:n])

		// Short frame must return error, not panic.
		_, err = srv.decode([]byte{1, 2, 3, 4, 5})
		assert.Error(t, err)
	})

	t.Run("failed decode does not leak unverified bytes", func(t *testing.T) {
		mac := hmac.New(md5.New, key)
		badFrame := integrityFrame(mac, 0, []byte("secret-data"))
		// Corrupt HMAC byte.
		badFrame[len(badFrame)-8] ^= 0xff

		conn := &digestMD5IntegrityConn{
			conn:      &bytesConn{r: bytes.NewReader(badFrame)},
			encodeMAC: hmac.New(md5.New, key),
			decodeMAC: hmac.New(md5.New, key),
		}
		buf := make([]byte, 32)
		_, err := conn.Read(buf)
		require.Error(t, err)

		// Subsequent Read must see EOF, never the unverified bytes left in readBuf.
		n, err := conn.Read(buf)
		assert.Equal(t, 0, n)
		assert.Equal(t, io.EOF, err)

		_ = rc4.NewCipher
	})
}

func TestNewAesConnRejectsInvalidIVLength(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	key := make([]byte, 16)
	_, err := newAesConn(client, key, key, []byte("short"), make([]byte, 16))
	assert.Error(t, err)

	_, err = newAesConn(client, key, key, make([]byte, 16), []byte("short"))
	assert.Error(t, err)
}

func TestBlockReaderDeadlineEnforcedWithBufferedChunk(t *testing.T) {
	tab := crc32.MakeTable(crc32.Castagnoli)
	pkt := buildReadPacket(t, 0, 1, true, []byte("bar\n"), tab, 512)
	stream := newBlockReadStream(bytes.NewReader(pkt), 512, tab, 4)

	br := &BlockReader{
		Block: &hdfs.LocatedBlockProto{
			B: &hdfs.ExtendedBlockProto{NumBytes: proto.Uint64(4)},
		},
		stream: stream,
	}

	require.NoError(t, br.SetDeadline(time.Now().Add(50*time.Millisecond)))
	buf := make([]byte, 2)
	n, err := br.Read(buf)
	require.NoError(t, err)
	assert.Equal(t, "ba", string(buf[:n]))

	time.Sleep(60 * time.Millisecond)
	_, err = br.Read(buf)
	assert.Error(t, err)
}
