package security

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tokenIdentifier assembles a token identifier per
// AbstractDelegationTokenIdentifier.writeImpl: byte 0 + Text owner + Text
// renewer + Text realUser + vLong issueDate + vLong maxDate + vInt
// sequenceNumber + vInt masterKeyId.
func tokenIdentifier(owner string, issueDate, maxDate int64, seq, masterKeyId int) []byte {
	data := &bytes.Buffer{}
	data.WriteByte(0x00) // version
	data.Write(vInt(len(owner)))
	data.WriteString(owner)
	data.Write(vInt(0)) // renewer (empty)
	data.Write(vInt(0)) // realUser (empty)
	data.Write(vInt(int(issueDate)))
	data.Write(vInt(int(maxDate)))
	data.Write(vInt(seq))
	data.Write(vInt(masterKeyId))
	return data.Bytes()
}

func TestParseDelegationTokenIdentifier(t *testing.T) {
	issueDate := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	maxDate := issueDate + 8*24*3600*1000 // ~8 days later

	ident, err := ParseDelegationTokenIdentifier(
		tokenIdentifier("hdfsuser1", issueDate, maxDate, 7, 3))
	require.NoError(t, err)

	assert.Equal(t, "hdfsuser1", ident.Owner)
	assert.Equal(t, "", ident.Renewer)
	assert.Equal(t, "", ident.RealUser)
	assert.Equal(t, 7, ident.SequenceNumber)
	assert.Equal(t, 3, ident.MasterKeyId)
	assert.Equal(t, issueDate, ident.IssueDate)
	assert.Equal(t, maxDate, ident.MaxDate)

	lifetime := time.Duration(ident.MaxDate-ident.IssueDate) * time.Millisecond
	assert.Equal(t, 8*24*time.Hour, lifetime)
}

func TestTokenMaxDate(t *testing.T) {
	issueDate := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	maxDate := issueDate + 8*24*3600*1000

	token := &Token{Identifier: tokenIdentifier("", issueDate, maxDate, 0, 0)}

	maxDateGot, err := token.MaxDate()
	require.NoError(t, err)
	assert.Equal(t, time.UnixMilli(maxDate), maxDateGot)
}

func TestParseDelegationTokenIdentifierErrors(t *testing.T) {
	// Bad version.
	_, err := ParseDelegationTokenIdentifier([]byte{0x09, 0x00})
	assert.Error(t, err)

	// Truncated.
	_, err = ParseDelegationTokenIdentifier([]byte{0x00, 0x03, 'a', 'b'})
	assert.Error(t, err)

	// Empty.
	_, err = ParseDelegationTokenIdentifier(nil)
	assert.Error(t, err)
}

func TestTokenOwner(t *testing.T) {
	issueDate := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

	token := &Token{Identifier: tokenIdentifier("hdfsuser1", issueDate, issueDate, 0, 0)}

	owner, err := token.Owner()
	require.NoError(t, err)
	assert.Equal(t, "hdfsuser1", owner)

	_, err = (&Token{Identifier: []byte{0x09}}).Owner()
	assert.Error(t, err)
}
