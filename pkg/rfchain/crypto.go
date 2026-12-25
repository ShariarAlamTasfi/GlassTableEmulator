package rfchain

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

// Hash returns the lowercase hex SHA-256 of v's canonical JSON encoding.
func Hash(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}

	h := sha256.Sum256(b)

	return hex.EncodeToString(h[:])
}

func CommandHash(c Command) string { return Hash(c) }
func EntryHash(e Entry) string     { return Hash(e) }
func (s *State) Root() string      { return Hash(s) }

func commandBytes(c Command) []byte {
	c.Signature = ""
	c.BrokerSignature = ""
	b, _ := json.Marshal(c)

	return append([]byte("rfchain-command-v1:"), b...)
}

func SignCommand(c *Command, key ed25519.PrivateKey) {
	c.Signature = hex.EncodeToString(ed25519.Sign(key, commandBytes(*c)))
}

func brokerCommandBytes(c Command) []byte {
	c.BrokerSignature = ""
	b, _ := json.Marshal(c)

	return append([]byte("rfchain-broker-leg-v3:"), b...)
}

func SignBrokerCommand(c *Command, key ed25519.PrivateKey) {
	c.BrokerSignature = hex.EncodeToString(ed25519.Sign(key, brokerCommandBytes(*c)))
}

func VerifyBrokerActor(cfg Config, c Command, expected string) error {
	pub, err := hex.DecodeString(cfg.AccountKeys[expected])
	if expected == "" || err != nil || len(pub) != ed25519.PublicKeySize {
		return errors.New("unknown source broker")
	}

	sig, err := hex.DecodeString(c.BrokerSignature)
	if err != nil || !ed25519.Verify(pub, brokerCommandBytes(c), sig) {
		return errors.New("invalid source broker signature")
	}

	return nil
}

func VerifyActor(cfg Config, c Command, expected string) error {
	if expected == "" || c.Actor != expected {
		return errors.New("actor mismatch")
	}

	pub, err := hex.DecodeString(cfg.AccountKeys[expected])
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return errors.New("unknown actor")
	}

	sig, err := hex.DecodeString(c.Signature)
	if err != nil || !ed25519.Verify(pub, commandBytes(c), sig) {
		return errors.New("invalid actor signature")
	}

	return nil
}

func SignBlockHeader(h BlockHeader, member string, key ed25519.PrivateKey) Attestation {
	return Attestation{
		Member:    member,
		Signature: hex.EncodeToString(ed25519.Sign(key, blockHeaderBytes(h))),
	}
}

func Quorum(n int) int { return n - (n-1)/3 }

// VerifyCertificate checks finality phase, Merkle block inclusion proof, and a
// valid quorum of distinct Ed25519 committee signatures over the block header.
func VerifyCertificate(cfg Config, c Certificate) error {
	if c.Phase != "final" {
		return errors.New("executed finality certificate required")
	}

	if err := VerifyBlockProof(c.Entry, c.Block); err != nil {
		return err
	}

	return verifyAttestations(cfg, c, blockHeaderBytes(c.Block.Header))
}

func verifyAttestations(cfg Config, c Certificate, msg []byte) error {
	if c.Entry.Network != cfg.Network || c.Entry.Height == 0 || c.Entry.CommandHash == "" || c.Entry.StateRoot == "" {
		return errors.New("invalid certificate context")
	}

	committee, ok := cfg.Committees[c.Entry.Domain]
	if !ok || len(committee.Members) < 4 || len(committee.Members)%3 != 1 {
		return errors.New("unknown or invalid committee")
	}

	keys := make(map[string]string, len(committee.Members))
	publicKeys := make(map[string]bool, len(committee.Members))

	for _, m := range committee.Members {
		if _, exists := keys[m.ID]; exists || m.ID == "" {
			return errors.New("duplicate or empty committee member")
		}

		pub, err := hex.DecodeString(m.PublicKey)
		if err != nil || len(pub) != ed25519.PublicKeySize {
			return errors.New("invalid committee public key")
		}

		canonical := hex.EncodeToString(pub)
		if publicKeys[canonical] {
			return errors.New("committee identities share a public key")
		}

		publicKeys[canonical] = true
		keys[m.ID] = canonical
	}

	seen := make(map[string]bool, len(c.Signatures))

	for _, a := range c.Signatures {
		if seen[a.Member] {
			return errors.New("repeated certificate signer")
		}

		seen[a.Member] = true

		pub, err := hex.DecodeString(keys[a.Member])
		if err != nil || len(pub) != ed25519.PublicKeySize {
			return errors.New("unregistered certificate signer")
		}

		sig, err := hex.DecodeString(a.Signature)
		if err != nil || !ed25519.Verify(pub, msg, sig) {
			return fmt.Errorf("invalid finality signature from %s", a.Member)
		}
	}

	if len(seen) < Quorum(len(committee.Members)) {
		return errors.New("insufficient certificate quorum")
	}

	return nil
}

func copyWire(src, dst any) error {
	b, err := json.Marshal(src)
	if err != nil {
		return err
	}

	return json.Unmarshal(b, dst)
}
