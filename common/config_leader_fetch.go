package common

import "fmt"

// validateHeadLeaderExclusive rejects database.sharedState.headMesh together
// with any evm.chainTracker.leaderFetch. Each elects one replica to fetch
// latest: the mesh per upstream, leader fetch per network. Together a
// network has two leaders: the network leader's block clock leaves an
// upstream's turn to a trusted mesh leader on another replica, so that
// network leader neither fetches the block body its fullBlocks seed needs
// nor publishes the head to its followers.
func (c *Config) validateHeadLeaderExclusive() error {
	if c.Database == nil || c.Database.SharedState == nil || !c.Database.SharedState.HeadMesh.IsEnabled() {
		return nil
	}
	for _, p := range c.Projects {
		if p == nil {
			continue
		}
		if p.NetworkDefaults != nil && p.NetworkDefaults.Evm.leaderFetchEnabled() {
			return fmt.Errorf("project %q: networkDefaults.evm.chainTracker.leaderFetch and database.sharedState.headMesh cannot both be enabled; choose one head-fetch leader election", p.Id)
		}
		for _, n := range p.Networks {
			if n != nil && n.Evm.leaderFetchEnabled() {
				return fmt.Errorf("project %q network %q: evm.chainTracker.leaderFetch and database.sharedState.headMesh cannot both be enabled; choose one head-fetch leader election", p.Id, n.NetworkId())
			}
		}
	}
	return nil
}

func (e *EvmNetworkConfig) leaderFetchEnabled() bool {
	return e != nil && e.ChainTracker != nil && e.ChainTracker.LeaderFetch != nil && e.ChainTracker.LeaderFetch.Enabled
}
