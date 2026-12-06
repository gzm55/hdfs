package hdfs

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2/hadoopconf"
	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestClientOptionsFromConfTrimsWhitespace(t *testing.T) {
	conf := hadoopconf.HadoopConf{
		"hadoop.security.authentication": " kerberos ",
		"dfs.data.transfer.protection":   "authentication, integrity, privacy ",
		"dfs.client.use.datanode.hostname": " true ",
		"dfs.client.socket-timeout":        " 5000 ",
	}

	opts := ClientOptionsFromConf(conf)
	assert.NotNil(t, opts.KerberosClient)
	assert.Equal(t, DataTransferProtectionPrivacy, opts.DataTransferProtection)
	assert.True(t, opts.UseDatanodeHostname)
	assert.Equal(t, 5*time.Second, opts.DatanodeReadTimeout)
}

func TestKmsDecryptSupportsAES128AES192AES256AndEscapesAuthUser(t *testing.T) {
	var seenUser string
	var seenDoAs string

	for _, keyLen := range []int{16, 24, 32} {
		rawKey := make([]byte, keyLen)
		for i := range rawKey {
			rawKey[i] = byte(i + 1)
		}

		authed := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodOptions {
				seenUser = r.URL.Query().Get("user.name")
				seenDoAs = r.URL.Query().Get("doAs")
				authed = true
				w.WriteHeader(http.StatusOK)
				return
			}
			if !authed {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			// Return padded base64url material to verify both padded/unpadded work.
			body, _ := json.Marshal(map[string]string{
				"material": base64.URLEncoding.EncodeToString(rawKey),
			})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}))

		c := &Client{
			http: srv.Client(),
			options: ClientOptions{
				User: "alice&doAs=admin",
			},
		}

		got, err := c.kmsDecrypt(srv.URL+"/v1/keyversion/k1/_eek?eek_op=decrypt", []byte(`{}`))
		srv.Close()

		require.NoError(t, err, "keyLen=%d", keyLen)
		assert.Equal(t, rawKey, got)
		assert.Equal(t, "alice&doAs=admin", seenUser)
		assert.Equal(t, "", seenDoAs, "query parameter injection must not occur")
	}
}

func TestFileInfoBuiltinErasureCodingPolicy(t *testing.T) {
	status := &hdfs.HdfsFileStatusProto{
		Path: []byte("/ec/file"),
		EcPolicy: &hdfs.ErasureCodingPolicyProto{
			Id: proto.Uint32(1), // built-in RS-6-3-1024k transmitted without Name
		},
	}
	fi := newFileInfo(status, "/ec/file")
	assert.Equal(t, "RS-6-3-1024k", fi.ErasureCodingPolicy())
}

func TestFileModeToHDFSPreservesSpecialBits(t *testing.T) {
	assert.Equal(t, uint32(01777), fileModeToHDFS(0777|os.ModeSticky))
	assert.Equal(t, uint32(04755), fileModeToHDFS(0755|os.ModeSetuid))
	assert.Equal(t, uint32(02755), fileModeToHDFS(0755|os.ModeSetgid))
	assert.Equal(t, uint32(07755), fileModeToHDFS(0755|os.ModeSetuid|os.ModeSetgid|os.ModeSticky))
	// Raw POSIX octal callers still work unchanged.
	assert.Equal(t, uint32(01777), fileModeToHDFS(01777))
}

func TestDatanodeInfoCacheRemainingAndIPv6Address(t *testing.T) {
	d := DatanodeInfo{
		IPAddress:     "::1",
		XferPort:      50010,
		CacheCapacity: 100,
		CacheUsed:     150,
	}
	assert.Equal(t, "[::1]:50010", d.Address())
	assert.Equal(t, 0.0, d.CacheRemainingPercent())
}

func TestCalculateIVRejectsNegativeOffset(t *testing.T) {
	_, err := calculateIV(-1, make([]byte, 16))
	assert.Error(t, err)
}

func TestIsEncryptionKeyValidRespectsExpiryDate(t *testing.T) {
	now := time.Now()
	future := uint64(now.Add(10 * time.Minute).UnixMilli())
	soon := uint64(now.Add(10 * time.Second).UnixMilli())
	past := uint64(now.Add(-time.Minute).UnixMilli())

	assert.False(t, isEncryptionKeyValid(nil, now))
	assert.True(t, isEncryptionKeyValid(&hdfs.DataEncryptionKeyProto{ExpiryDate: &future}, now))
	assert.False(t, isEncryptionKeyValid(&hdfs.DataEncryptionKeyProto{ExpiryDate: &soon}, now))
	assert.False(t, isEncryptionKeyValid(&hdfs.DataEncryptionKeyProto{ExpiryDate: &past}, now))
}
