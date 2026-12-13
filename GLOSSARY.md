# ZooKeeper client

The terms this client uses for what it keeps on behalf of its user while connections
to ZooKeeper servers come and go.

## Session

**Session**:
The relationship between a client and the ZooKeeper ensemble. It can outlive many
connections, and ephemeral nodes belong to it.
_Avoid_: Connection

**Last zxid**:
The newest change of the ensemble that the client has seen in this **Session**.

**Refused**:
A handshake in which the server hung up without an answer. The **Session** may still
exist.
_Avoid_: Rejected, expired

**Expired**:
Said of a **Session** that the server has declared gone, along with its ephemeral nodes.
_Avoid_: Refused, disconnected, invalid

## Watches

**Watch**:
A one-time request to hear about the next change to a node.
_Avoid_: Watcher, subscription

**Deliver**:
To finish a **Watch** by handing its owner the change it was waiting for.
_Avoid_: Notify, fire, trigger

**End**:
To finish a **Watch** without a change, telling its owner why.
_Avoid_: Invalidate, cancel

**Forget**:
To drop a **Watch** whose owner has given up on it, without telling anybody.
_Avoid_: Remove, unwatch

**Restore**:
To register a **Watch** again on a new connection, so that changes since the
**Last zxid** aren't missed.
_Avoid_: Reset, re-register

## Nodes

**Protected node**:
An ephemeral node whose name lets its creator recognize it if the server's reply to
its creation was lost.
_Avoid_: Lock node, GUID node

**Abandon**:
To give up on a **Protected node** that may or may not exist, and have it removed in
the background.
_Avoid_: Delete, forget
