# Common Recipes

`OnlineRecipes.cs` covers Pool, RankPool, joining a public Room or a known Room ID, private Rooms, Party, Ticket cancel races, the three channels,
network diagnostics, and exit. It depends only on the public C# API of `com.cysj.online`; replace `matchKey`, `partyKey`, message codes, and gameplay data with
the protocol your project has already confirmed, and do not copy the sample's business constants.

Event registration, Room reconnect, and migration should be subscribed with named callbacks by a scene-resident component, and the same set of callbacks unsubscribed in `OnDestroy`. Do not
subscribe with anonymous lambdas and then forget to unbind them, and do not create a second Ticket when the first connection attempt fails.
