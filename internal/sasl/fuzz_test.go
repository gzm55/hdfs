package sasl

import (
	"bytes"
	"testing"
)

func FuzzParseChallenge(f *testing.F) {
	f.Add([]byte(`realm="default",nonce="abc123==",qop="auth",charset=utf-8,algorithm=md5-sess`))
	f.Add([]byte(`realm="default",nonce="abc123==",qop="auth,auth-int,auth-conf",cipher="rc4-40,rc4-56,rc4,des,3des",charset=utf-8,algorithm=md5-sess`))
	f.Add([]byte(`realm="a\"b\\c", nonce="xyz", qop="auth-int"`))
	f.Add([]byte(`nonce="only-nonce"`))
	f.Add([]byte(`qop="auth"`))
	f.Add([]byte(`realm="unterminated`))
	f.Add([]byte(``))
	f.Add([]byte(`===,,,`))

	f.Fuzz(func(t *testing.T, data []byte) {
		ch, err := ParseChallenge(data)
		if err != nil {
			return
		}

		if len(ch.Qop) == 0 {
			t.Fatalf("ParseChallenge succeeded with empty Qop for input %q", data)
		}
		if ch.Nonce == "" {
			t.Fatalf("ParseChallenge succeeded with empty Nonce for input %q", data)
		}

		// Ensure downstream handshake processing does not panic on any parsed challenge.
		dgst := &DigestMD5Handshake{
			AuthID:   []byte("user"),
			Passwd:   "secret",
			Hostname: "localhost",
			Service:  "hdfs",
			Cnonce:   "fixed-cnonce",
		}
		_, _ = dgst.ChallengeStep1(data)
	})
}

func FuzzRFC2831WrapUnwrap(f *testing.F) {
	const testA1 = "test-session-a1-material"

	f.Add([]byte("hello hdfs"))
	f.Add([]byte(""))
	f.Add([]byte{0x00, 0x01, 0x00, 0x00, 0x00, 0x00})
	f.Add(make([]byte, 16))
	f.Add(bytes.Repeat([]byte{0xff}, 32))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64*1024 {
			return
		}

		// Fuzz Unwrap against arbitrary untrusted frames for both integrity and privacy modes.
		for _, tc := range []struct {
			qop    string
			cipher string
		}{
			{QopIntegrity, ""},
			{QopPrivacy, "rc4"},
		} {
			w, err := NewRFC2831Wrap(testA1, tc.qop, tc.cipher)
			if err != nil {
				t.Fatalf("NewRFC2831Wrap(%q, %q) failed: %v", tc.qop, tc.cipher, err)
			}
			_, _ = w.Unwrap(data)

			// Verify Wrap -> Unwrap round-trip consistency on arbitrary plaintext.
			sender, err := NewRFC2831Wrap(testA1, tc.qop, tc.cipher)
			if err != nil {
				t.Fatalf("NewRFC2831Wrap(%q, %q) failed: %v", tc.qop, tc.cipher, err)
			}
			receiver, err := NewRFC2831Wrap(testA1, tc.qop, tc.cipher)
			if err != nil {
				t.Fatalf("NewRFC2831Wrap(%q, %q) failed: %v", tc.qop, tc.cipher, err)
			}
			// Mirror server/client roles by swapping receiver's own send/recv keys.
			receiver.recvMAC, receiver.sendMAC = receiver.sendMAC, receiver.recvMAC
			receiver.decryptor, receiver.encryptor = receiver.encryptor, receiver.decryptor

			wrapped := sender.Wrap(data)
			got, err := receiver.Unwrap(wrapped)
			if err != nil {
				t.Fatalf("Unwrap(Wrap(%d bytes)) failed for %q: %v", len(data), tc.qop, err)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("round-trip mismatch for %q: got %x, want %x", tc.qop, got, data)
			}
		}
	})
}
