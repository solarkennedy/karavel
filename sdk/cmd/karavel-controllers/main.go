// karavel-controllers runs the controllers that have moved to Tier B
// (docs/ARCHITECTURE.md §6a): today the ReplicaSet controller. It is a
// co-located client of the gateway's SDK door; run it on the gateway's
// machine, with kube-controller-manager's own copy of each controller
// here turned off (--controllers=*,-replicaset-controller).
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/solarkennedy/karavel/sdk"
	"github.com/solarkennedy/karavel/sdk/replicaset"
)

func main() {
	socket := flag.String("sdk-socket", "", "the gateway's SDK door (karavel-bench gateway --sdk-socket)")
	burst := flag.Int("burst", 2000, "most pods one sync of a ReplicaSet creates or deletes")
	workers := flag.Int("workers", 4, "ReplicaSets synced concurrently")
	events := flag.Bool("events", true, "record SuccessfulCreate / SuccessfulDelete events")
	stagingMiB := flag.Int("staging-mib", 0, "write staging region (0: the gateway's default)")
	statsSecs := flag.Int("stats-secs", 30, "print statistics this often (0: never)")
	flag.Parse()
	if *socket == "" {
		fmt.Fprintln(os.Stderr, "--sdk-socket is required")
		os.Exit(2)
	}
	c, err := sdk.Dial(*socket, *stagingMiB)
	if err != nil {
		log.Fatalf("dial %s: %v", *socket, err)
	}
	f := sdk.NewFollower(c)
	rc := replicaset.New(c, f, replicaset.Options{Burst: *burst, Workers: *workers, Events: *events})
	t0 := time.Now()
	if err := f.Start(); err != nil {
		log.Fatalf("list: %v", err)
	}
	log.Printf("replicaset controller on the SDK door %s: listed in %s, at index %d",
		*socket, time.Since(t0).Round(time.Microsecond), f.Applied())
	if *statsSecs > 0 {
		go func() {
			for range time.Tick(time.Duration(*statsSecs) * time.Second) {
				s := &rc.Stats
				log.Printf("syncs=%d created=%d deleted=%d adopted=%d released=%d status_writes=%d batches=%d conflicts=%d errors=%d | ring: records=%d skipped=%d fallbacks=%d relists=%d decode_errors=%d",
					s.Syncs.Load(), s.Created.Load(), s.Deleted.Load(), s.Adopted.Load(), s.Released.Load(),
					s.StatusWrites.Load(), s.Batches.Load(), s.Conflicts.Load(), s.Errors.Load(),
					f.Records.Load(), f.Skipped.Load(), c.Fallbacks.Load(), f.Relists.Load(), f.DecodeErrors.Load())
			}
		}()
	}
	log.Fatalf("follower stopped: %v", rc.Run())
}
