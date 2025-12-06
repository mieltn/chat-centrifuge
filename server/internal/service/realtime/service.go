package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/centrifugal/centrifuge"
	"log"
	"net/http"
	"time"
)

type service struct {
	node    *centrifuge.Node
	handler http.Handler
}

func New() *service {
	node, err := centrifuge.New(centrifuge.Config{})
	if err != nil {
		panic(err)
	}

	// should decompose redis init later when agree on strategy for sharding/replication
	redisShardConfigs := []centrifuge.RedisShardConfig{
		{Address: "redis://localhost:6379"},
		//{Address: "redis://localhost:6380"}, // Uncomment for client-side sharding.
		//{Address: "redis+sentinel://localhost:26379?sentinel_master_name=mymaster"}, // Example for Redis Sentinel.
	}
	var redisShards []*centrifuge.RedisShard
	for _, redisConf := range redisShardConfigs {
		redisShard, err := centrifuge.NewRedisShard(node, redisConf)
		if err != nil {
			panic(err)
		}
		redisShards = append(redisShards, redisShard)
	}

	// used to deliver events between instances
	redisBroker, err := centrifuge.NewRedisBroker(node, centrifuge.RedisBrokerConfig{
		Shards: redisShards,
	})
	if err != nil {
		panic(err)
	}
	node.SetBroker(redisBroker)

	// when using redis, centrifuge will count clients by join/leave events
	// but more accurate presence this manager is needed
	presenceManager, err := centrifuge.NewRedisPresenceManager(node, centrifuge.RedisPresenceManagerConfig{
		Shards: redisShards,
	})
	if err != nil {
		panic(err)
	}
	node.SetPresenceManager(presenceManager)

	// called on connect before websocket established
	// can do authentication here as well
	// has to return connectreply
	node.OnConnecting(onConnecting)

	// configures client events handling
	node.OnConnect(onConnect)

	return &service{
		node: node,
		handler: auth(centrifuge.NewWebsocketHandler(node, centrifuge.WebsocketConfig{
			// cors for ws connection
			CheckOrigin: func(r *http.Request) bool {
				return true
			},
		})),
	}
}

func (s *service) Start(_ context.Context) error {
	if err := s.node.Run(); err != nil {
		return err
	}
	return nil
}

func (s *service) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.node.Shutdown(ctx); err != nil {
		log.Println(err)
	}
}

func (s *service) GetWebsocketHandler() http.Handler {
	return s.handler
}

func (s *service) Publish(channel, input string) error {
	payload := message{
		Input: input,
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(payload); err != nil {
		return err
	}
	if _, err := s.node.Publish(channel, buf.Bytes()); err != nil {
		return err
	}

	return nil
}

func auth(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		// Put authentication Credentials into request Context.
		// Since we don't have any session backend here we simply
		// set user ID as empty string. Users with empty ID called
		// anonymous users, in real app you should decide whether
		// anonymous users allowed to connect to your server or not.
		cred := &centrifuge.Credentials{
			UserID: "",
		}
		newCtx := centrifuge.SetCredentials(ctx, cred)
		r = r.WithContext(newCtx)
		h.ServeHTTP(w, r)
	})
}

func onConnecting(ctx context.Context, e centrifuge.ConnectEvent) (centrifuge.ConnectReply, error) {
	cred, _ := centrifuge.GetCredentials(ctx)
	log.Println(cred)
	return centrifuge.ConnectReply{}, nil
}

func onConnect(client *centrifuge.Client) {
	client.OnSubscribe(func(e centrifuge.SubscribeEvent, cb centrifuge.SubscribeCallback) {
		cb(centrifuge.SubscribeReply{
			Options: centrifuge.SubscribeOptions{
				EmitPresence:  true, // client would emit presence heartbeats
				EmitJoinLeave: true, // subscribing client will emit join leave events
				PushJoinLeave: true, // join leave events will be pushed to clients
			},
		}, nil)
		log.Printf("client subscribes on channel %s", e.Channel)
	})

	// configure how to handle presence events
	client.OnPresence(func(e centrifuge.PresenceEvent, cb centrifuge.PresenceCallback) {
		//log.Printf("[user %s] calls presence on %s", client.UserID(), e.Channel)
		//
		//if !client.IsSubscribed(e.Channel) {
		//	cb(centrifuge.PresenceReply{}, centrifuge.ErrorPermissionDenied)
		//	return
		//}
		cb(centrifuge.PresenceReply{}, nil)
	})

	// there are functions like getCurrentYear from server or getHistory
	// those functions are handled by rpc calls from client, to enable them you need to configure onRPC
	client.OnRPC(func(e centrifuge.RPCEvent, cb centrifuge.RPCCallback) {
		cb(centrifuge.RPCReply{}, nil)
	})

	client.OnDisconnect(func(e centrifuge.DisconnectEvent) {
		log.Printf("client disconnected")
	})
}
