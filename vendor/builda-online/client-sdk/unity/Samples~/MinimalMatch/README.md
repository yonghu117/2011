# Minimal Match2

Following the minimal flow in the package root README, get the runtime token from the Builda host, listen to `MatchTicketUpdated`, call
`JoinPoolAsync`, then enter the Room with `WaitAndConnectMatchedRoomAsync`; the real data connection completes confirmation automatically, and a requeue caused by a peer's
Confirm failure is recovered by the SDK on the same Ticket. After a connection failure, first use `SettleMatchTicketAsync` to
settle the Ticket into an authoritative terminal state, then open the next matchmaking attempt. Sample code must not fill in player count, team structure, or bot policy.
