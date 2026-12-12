package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/server"
)

func parseChange(line string) (raft.ConfigChange, error) {
	var change raft.ConfigChange
	invalid := errors.New("use add-learner, promote or remove followed by an ID")
	fields := strings.Fields(line)
	if len(fields) != 2 {
		return change, invalid
	}
	switch fields[0] {
	case "add-learner":
		change.Type = raft.AddLearner
	case "promote":
		change.Type = raft.PromoteLearner
	case "remove":
		change.Type = raft.RemoveMember
	default:
		return change, invalid
	}
	id, e := strconv.ParseUint(fields[1], 10, 64)
	if e != nil || id == 0 {
		return change, invalid
	}
	change.ID = id
	return change, nil
}
func adminHandler(parent context.Context, a *server.Admin) func(string) (string, error) {
	return func(line string) (string, error) {
		change, e := parseChange(line)
		if e != nil {
			return "", e
		}
		ctx, cancel := context.WithTimeout(parent, 4*time.Second)
		defer cancel()
		return "", a.Change(ctx, change)
	}
}
