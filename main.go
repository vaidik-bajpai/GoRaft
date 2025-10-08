package main

import (
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/rpc"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

func main() {
	port := flag.Int("port", 8080, "port address for the raft server")
	id := flag.String("id", uuid.New().String(), "unique id for the node")
	lAddr := flag.String("lAddr", "", "address of the leader")
	flag.Parse()

	logger, _ := zap.NewDevelopment()
	defer logger.Sync()

	raft := NewRaft(*id, *port, logger)
	rpc.Register(raft)
	rpc.HandleHTTP()

	if *lAddr != "" {
		go func() {
			args := JoinClusterArgs{
				ID:      raft.ID,
				Address: fmt.Sprintf("localhost:%d", *port),
			}

			var res JoinClusterRes

			logger.Info("dialing to the leader", zap.String("address", *lAddr))

			c, err := rpc.DialHTTP("tcp", *lAddr)
			if err != nil {
				logger.Fatal("could not dial to the rpc leader node", zap.Error(err), zap.String("address", *lAddr))
			}

			logger.Info("sending join request to the leader", zap.String("address", *lAddr))

			err = c.Call("Raft.Join", args, &res)
			c.Close()
			if err != nil {
				logger.Fatal("could not join the cluster", zap.Error(err))
			} else {
				raft.mu.Lock()
				raft.becomeFollower(res.Term)
				raft.mu.Unlock()
				logger.Info("successfully joined the cluster", zap.Any("response", res))
			}

			raft.mu.Lock()
			raft.setMemberViaMap(res.Members)
			raft.mu.Unlock()
		}()
	}

	l, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		logger.Fatal("error occurred while trying to establish a listener", zap.Error(err))
	}
	defer l.Close()

	go raft.runElectionTimer()

	logger.Info("starting the rpc server at port", zap.Int("port", *port))
	http.Serve(l, nil)
}
