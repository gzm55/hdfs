package sasl

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseChallengeEdgeCases(t *testing.T) {
	// Empty quoted realm and whitespace inside qop/cipher lists.
	ch, err := ParseChallenge([]byte(`realm="", nonce="abc123", qop="auth, auth-int, auth-conf", cipher="rc4-40, rc4", maxbuf=65536`))
	require.NoError(t, err)
	assert.Equal(t, "", ch.Realm)
	assert.Equal(t, "abc123", ch.Nonce)
	assert.Equal(t, Qops{"auth", "auth-int", "auth-conf"}, ch.Qop)
	assert.Equal(t, []string{"rc4-40", "rc4"}, ch.Cipher)

	// Escaped quote inside realm.
	ch, err = ParseChallenge([]byte(`realm="a\"b", nonce="xyz", qop="auth"`))
	require.NoError(t, err)
	assert.Equal(t, `a"b`, ch.Realm)

	// Missing nonce must fail.
	_, err = ParseChallenge([]byte(`realm="default", qop="auth"`))
	assert.Error(t, err)
}

func TestChallengeStep2MalformedInputs(t *testing.T) {
	dgst := &DigestMD5Handshake{
		Passwd:   "secret",
		AuthID:   []byte("chris"),
		Hostname: "elwood.innosoft.com",
		Service:  "imap",
		Cnonce:   "OA6MHXh6VqTrRk",
	}

	// Calling before ChallengeStep1 must return an error, not panic.
	assert.Error(t, dgst.ChallengeStep2([]byte("rspauth=abc")))

	challenge := `realm="elwood.innosoft.com", nonce="OA6MG9tEQGm2hh", qop="auth", algorithm=md5-sess, charset=utf-8`
	_, err := dgst.ChallengeStep1([]byte(challenge))
	require.NoError(t, err)

	// Missing '=' used to panic with index out of range [1].
	assert.Error(t, dgst.ChallengeStep2([]byte("rspauth")))
	assert.Error(t, dgst.ChallengeStep2([]byte("")))
	assert.Error(t, dgst.ChallengeStep2([]byte("rspauth=deadbeef")))
}

func TestRFC2831WrapIntegrityAndPrivacy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		qop    string
		cipher string
	}{
		{"integrity", QopIntegrity, ""},
		{"privacy-rc4", QopPrivacy, "rc4"},
		{"privacy-rc4-56", QopPrivacy, "rc4-56"},
		{"privacy-rc4-40", QopPrivacy, "rc4-40"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a1 := "session-key-material:nonce:cnonce"
			clientWrap, err := NewRFC2831Wrap(a1, tc.qop, tc.cipher)
			require.NoError(t, err)
			serverWrap, err := NewRFC2831Wrap(a1, tc.qop, tc.cipher)
			require.NoError(t, err)
			// Swap send/recv keys so serverWrap can unwrap clientWrap's output.
			serverWrap.recvMAC = clientWrap.sendMAC
			if tc.qop == QopPrivacy {
				serverWrap.decryptor = clientWrap.encryptor
				// Re-create separate RC4 state for decryptor with same key.
				w2, err := NewRFC2831Wrap(a1, tc.qop, tc.cipher)
				require.NoError(t, err)
				serverWrap.decryptor = w2.encryptor
			}

			msg := []byte("hello hadoop rpc")
			wrapped := clientWrap.Wrap(msg)
			unwrapped, err := serverWrap.Unwrap(wrapped)
			require.NoError(t, err)
			assert.Equal(t, msg, unwrapped)

			// Tampered byte fails integrity check.
			bad := append([]byte(nil), wrapped...)
			bad[0] ^= 0xff
			_, err = serverWrap.Unwrap(bad)
			assert.Error(t, err)
		})
	}

	// Unsupported cipher must be rejected in privacy mode.
	_, err := NewRFC2831Wrap("a1", QopPrivacy, "3des")
	assert.Error(t, err)
}
