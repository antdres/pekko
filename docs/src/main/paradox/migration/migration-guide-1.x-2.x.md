---
project.description: Migrating to Apache Pekko 2.0.
---
# Migration from Apache Pekko 1.x to 2.x

Apache Pekko 2.x is not @ref:[Binary Compatible](../common/binary-compatibility-rules.md) with Apache Pekko 1.x.

The major difference is that some deprecated code has been removed but there are also a small number of
breaking changes where deprecation was not feasible.

It is possible that some simple code compiled with Pekko 1.x libs will work with Pekko 2.x but you should not
rely on this.

Pekko 1.x is still maintained and major bugs will be fixed in it.

## Start by upgrading to latest Pekko 1.x releases

Some of the changes in Pekko 2.x have been backported although these changes are normally only done when they fix
important bugs.

Some additional code has been deprecated in the most recent 1.x releases and the compile warnings will help you with
moving onto better supported APIs.

## Change any code that relies on deprecated APIs in Pekko 1.x

Not every deprecated API has been removed in Pekko 2.x but many have been.

Java API users may find that they have more deprecations to deal with because the Scala API is more stable and there
were a few mistakes in the Java API where Scala classes leaked into some of the Java API methods.

## Additional Breaking Changes in Pekko 2.x

An example is in the Scala DSL for Flow and Source, the `watchTermination` function call no longer needs an empty param
list before a second param list. Instead of `watchTermination(){ ... }`, you now must use `watchTermination{ ... }`.
([PR2378](https://github.com/apache/pekko/pull/2378))

### Inbound remote deployment honours `use-unsafe-remote-features-outside-cluster`

In Pekko 1.x, `pekko.remote.use-unsafe-remote-features-outside-cluster` only stopped a node from deploying actors on
*other* nodes. A node that did not use Pekko Cluster still accepted remote deployment requests that other nodes sent
to it, even with the setting at its default `off`. In Pekko 2.x the setting is honoured in both directions: a node
that neither uses Cluster nor sets it to `on` now drops inbound remote deployment requests and logs them with a
security marker.

If you use remote deployment without Pekko Cluster, set

```
pekko.remote.use-unsafe-remote-features-outside-cluster = on
```

on the node that is deployed *onto* as well as on the node that deploys. If only the deploying node has it enabled,
the target drops the request and logs it with a security marker; the deploying node gets an `ActorRef` for an actor
that was never created, and sees it terminate shortly afterwards instead of receiving replies. See
@ref:[Remote Deployment](../remote-security.md#remote-deployment-security).
