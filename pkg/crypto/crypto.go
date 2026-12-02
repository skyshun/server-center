package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
)

var (
	// ErrInvalidCiphertext indicates malformed or tampered ciphertext.
	ErrInvalidCiphertext = errors.New("crypto: invalid or corrupted ciphertext")
	// ErrInvalidKey indicates the encryption key is empty or invalid.
	ErrInvalidKey = errors.New("crypto: invalid encryption key")
)

// DeriveKey32 normalizes an arbitrary master key string (hex or passphrase) into a 32-byte AES-256 key.
func DeriveKey32(masterKey string) ([]byte, error) {
	if masterKey == "" {
		return nil, ErrInvalidKey
	}
	if decoded, err := hex.DecodeString(masterKey); err == nil && len(decoded) == 32 {
		return decoded, nil
	}
	sum := sha256.Sum256([]byte(masterKey))
	return sum[:], nil
}

// EncryptString encrypts plaintext with AES-256-GCM and returns a base64-encoded payload (nonce || ciphertext).
func EncryptString(masterKey, plaintext string) (string, error) {
	key, err := DeriveKey32(masterKey)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("create aes cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("create gcm: %w", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("generate nonce: %w", err)
	}
	sealed := gcm.Seal(nonce, nonce, []byte(plaintext), nil)
	return base64.StdEncoding.EncodeToString(sealed), nil
}

// DecryptString decrypts a base64 AES-256-GCM payload produced by EncryptString.
func DecryptString(masterKey, encoded string) (string, error) {
	key, err := DeriveKey32(masterKey)
	if err != nil {
		return "", err
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", ErrInvalidCiphertext
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("create aes cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("create gcm: %w", err)
	}
	nonceSize := gcm.NonceSize()
	if len(raw) < nonceSize {
		return "", ErrInvalidCiphertext
	}
	nonce, ciphertext := raw[:nonceSize], raw[nonceSize:]
	plain, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return "", ErrInvalidCiphertext
	}
	return string(plain), nil
}

// GenerateRandomToken generates a cryptographically secure hex token with optional prefix.
func GenerateRandomToken(prefix string, numBytes int) (string, error) {
	if numBytes <= 0 {
		numBytes = 24
	}
	buf := make([]byte, numBytes)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", fmt.Errorf("read random bytes: %w", err)
	}
	return prefix + hex.EncodeToString(buf), nil
}

// HashSecret returns a lowercase hex SHA-256 digest of a high-entropy secret/token.
func HashSecret(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// VerifySecretHash compares a plaintext secret against a hex SHA-256 hash in constant time.
func VerifySecretHash(secret, expectedHash string) bool {
	actual := HashSecret(secret)
	return subtle.ConstantTimeCompare([]byte(actual), []byte(expectedHash)) == 1
}

// SHA256Reader computes the lowercase hex SHA-256 digest and total byte count from r.
func SHA256Reader(r io.Reader) (string, int64, error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return "", n, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// SHA256File streams a file to compute its SHA-256 hex digest and size in bytes.
func SHA256File(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	return SHA256Reader(f)
}
