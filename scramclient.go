package kafka

import (
	"crypto/sha256"
	"crypto/sha512"

	"github.com/IBM/sarama"
	"github.com/xdg-go/scram"
)

type xdgScramClient struct {
	*scram.Client
	*scram.ClientConversation
	scram.HashGeneratorFcn
}

// newSha256ScramClient returns a sarama.SCRAMClient backed by
// xdg-go/scram.
func newSha256ScramClient() sarama.SCRAMClient {
	return &xdgScramClient{HashGeneratorFcn: sha256.New}
}

func newSha512ScramClient() sarama.SCRAMClient {
	return &xdgScramClient{HashGeneratorFcn: sha512.New}
}

func (x *xdgScramClient) Begin(userName, password, authzID string) error {
	var err error
	x.Client, err = x.HashGeneratorFcn.NewClient(userName, password, authzID)
	if err != nil {
		return err
	}
	x.ClientConversation = x.Client.NewConversation()
	return nil
}

func (x *xdgScramClient) Step(challenge string) (string, error) {
	response, err := x.ClientConversation.Step(challenge)
	return response, err
}

func (x *xdgScramClient) Done() bool {
	return x.ClientConversation.Done()
}
