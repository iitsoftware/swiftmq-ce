# SwiftMQ Community Edition

SwiftMQ CE is an enterprise messaging router (JMS 1.1, AMQP 0.9.1/1.0, MQTT 3.1/3.1.1, federated router networks, SwiftMQ Streams). The repo is a Maven multi-module build (root artifact `com.swiftmq:swiftmq-ce`): a router kernel plus one module per Swiftlet, the GraalVM libraries for Streams, an integration testsuite and the distribution assembly.

## Rules
- Never use the `synchronized` keyword (methods or blocks). Use `java.util.concurrent.locks` (`ReentrantLock`, `ReentrantReadWriteLock`). Do not call foreign code (listeners, logging, other components) while holding a lock unless it must be held.
- Commit messages start with the Jira key, e.g. `SWIF-377: ...`. The base branch is `develop`.
- Never commit build outputs (`target/`). Run `mvn clean` after builds.
- Add a committed regression test for every fix wherever the module has a test setup.

## Build
- Java 21: the Swiftlet modules compile with maven-compiler-plugin `source`/`target` 21 (`router/` and `testsuite/` still set 11).
- Full build from the repo root: `mvn clean install`
- Single module with its dependencies: `mvn -pl swiftlets/<module> -am test` (e.g. `mvn -pl swiftlets/sys_topicmanager -am test`)

## Tests
- Unit tests use JUnit 5 + Mockito under `src/test/java` of a module, run by maven-surefire-plugin.
- Modules with unit tests:
  - `swiftlets/sys_queuemanager`: `MessageQueueStoreTxLeakTest` (`com.swiftmq.impl.queue.standard.queue`, store transactions aborted on failure; MessageQueue on a mocked SwiftletContext and PersistentStore with a real CacheImpl).
  - `swiftlets/sys_topicmanager`: `TopicBrokerTest`, `TopicTransactionTest`, `BrokerSubscriberIdTest` (`com.swiftmq.impl.topic.standard`) and `TopicAnnounceSenderTest` (`com.swiftmq.impl.topic.standard.announce`).
  - `swiftlets/sys_store`: `StoreVerifierTest` (`...store.standard.index`, page.db fixtures in a temp dir), `StableStoreTest` (`...cache`), `RecoveryManagerTest` (`...recover`), `CheckProcessorTest` (`...processor.check`, online `check` command), `StoreTransactionLeakTest` (`...store.standard`, txId accounting and undo of failed store transactions), `StoreTransactionRefUndoTest` (`...store.standard`, ReferenceMap changes reverted by the undo of store transactions, a message shared by two queues), `IndexAddCorruptPageTest` (`...index`); `TestStores` builds a test StoreContext (mocked, offline StableStore), `index.PageDbFixture` writes a small intact page.db, `index.ReferenceMaps` reads ReferenceMap counts.
- `testsuite/` is an integration suite (JUnit 4, sources under `src/main/java`) that runs against live routers; it is compiled but not run by the build.

## Layout
- `router/` — kernel: the `com.swiftmq.Router` launcher, shaded with the `swiftmq-client` artifact (separate repo), which carries the Swiftlet manager and the shared Swiftlet interfaces
- `swiftlets/sys_*` — one Swiftlet per module: sys_amqp, sys_authentication, sys_deploy, sys_jms, sys_jndi, sys_log, sys_mgmt, sys_mqtt, sys_net_netty, sys_queuemanager, sys_routing, sys_scheduler, sys_store, sys_streams, sys_threadpool, sys_timer, sys_topicmanager, sys_trace, sys_xa
- `graalvm/` — GraalVM polyglot/JavaScript libraries used by sys_streams
- `testsuite/` — integration tests against live routers
- `distribution/` — distribution assembly and Docker image (`distribution/docker`)

`CLAUDE_STORE_OPTIMIZATION.md` and `CODEX_STORE_OPTIMIZATION.md` are background notes on a store optimization, not instructions; `tasks/` holds working notes.
