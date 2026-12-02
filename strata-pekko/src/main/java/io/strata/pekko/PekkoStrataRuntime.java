package io.strata.pekko;

import io.strata.Codec;
import io.strata.EntityRef;
import com.typesafe.config.Config;
import io.strata.Ctx;
import io.strata.Durability;
import io.strata.spi.Index;
import io.strata.Entities;
import io.strata.durability.RecordedEntities;
import io.strata.durability.RuntimeCtx;
import io.strata.EntityType;
import io.strata.durability.Recording;
import io.strata.Services;
import io.strata.StrataException;
import io.strata.StrataRuntime;
import io.strata.StrataSettings;
import io.strata.TypeRef;
import io.strata.StrataException.Kind;
import io.strata.management.Introspection;
import io.strata.management.ManagementSettings;
import io.strata.management.Observability;
import io.strata.spi.RuntimeProvider;
import io.strata.spi.StateStore;
import io.strata.spi.StateStores;
import io.strata.pekko.Protocol.*;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.javadsl.AskPattern;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.cluster.MemberStatus;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.Entity;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityTypeKey;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.Join;

import java.lang.reflect.Type;
import java.util.Collection;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** Strata on Apache Pekko: one actor system per node, one sharded entity type per registration. */
public final class PekkoStrataRuntime implements StrataRuntime {
    private final StrataSettings settings;
    private final Services services;
    private final io.strata.seal.Seal seal;
    private final PekkoSettings pekko;
    private final Codec codec;
    private final ExecutorService io;
    /** Runs commands of entities that use services (they may block): one virtual thread each. */
    private final ExecutorService commands = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
    private final StateStore store;
    private final ActorSystem<Void> system;
    private final ClusterSharding sharding;
    private final Map<String, Registered<?>> types = new LinkedHashMap<>(); // guarded by itself
    private final java.time.Instant startedAt = java.time.Instant.now();
    /** Each node's store by actor system, so Pekko-created plugins (StoreLease) can reach it. */
    private static final Map<org.apache.pekko.actor.ActorSystem, StateStore> STORES = new java.util.concurrent.ConcurrentHashMap<>();

    static java.util.Optional<StateStore> storeOf(org.apache.pekko.actor.ActorSystem system) {
        return java.util.Optional.ofNullable(STORES.get(system));
    }
    private final Observability observability;
    private final String node;
    private final java.util.Deque<AutoCloseable> closeWith = new java.util.concurrent.ConcurrentLinkedDeque<>();

    private record Registered<S>(EntityType<S> type, EntityTypeKey<Msg> key) {}

    public PekkoStrataRuntime(StrataSettings settings, Services services) {
        this.settings = settings;
        this.services = services;
        this.seal = new io.strata.seal.Seal(settings.config());
        this.pekko = PekkoSettings.from(settings.config());
        this.codec = new Codec(settings);
        this.io = settings.newStoreExecutor();
        this.store = StateStores.create(settings, io);
        this.system = ActorSystem.create(Behaviors.empty(), pekko.systemName(), pekko.systemConfig());
        this.sharding = ClusterSharding.get(system);
        STORES.put(system.classicSystem(), store);
        Cluster cluster = Cluster.get(system);
        this.node = cluster.selfMember().address().toString();
        this.observability = new Observability(ManagementSettings.from(settings.config()), () -> node);
        if (pekko.clusterMode().equals("single")) {
            cluster.manager().tell(Join.create(cluster.selfMember().address()));
        }
        awaitUp(cluster);
        watchMembers();
        Config timers = settings.config().getConfig("strata.timers");
        if (timers.getBoolean("enabled")) {
            long every = timers.getDuration("poll-interval").toMillis();
            timerTicks.scheduleWithFixedDelay(this::pollTimers, every, every, TimeUnit.MILLISECONDS);
        }
    }

    private String onDivergence() {
        String v = settings.config().getString("strata.durability.on-divergence");
        if (!v.equals("stall") && !v.equals("abandon")) throw new StrataException("strata.durability.on-divergence must be stall or abandon, not " + v);
        return v;
    }

    /** Membership changes go to the event feed (type "cluster", id = the node), for Stratum and strata events. */
    private void watchMembers() {
        var watcher = system.systemActorOf(Behaviors.<org.apache.pekko.cluster.ClusterEvent.ClusterDomainEvent>receive((ctx, e) -> {
            switch (e) {
                case org.apache.pekko.cluster.ClusterEvent.MemberUp up -> observability.cluster("member-up", up.member().address().toString());
                case org.apache.pekko.cluster.ClusterEvent.UnreachableMember u -> observability.cluster("unreachable", u.member().address().toString());
                case org.apache.pekko.cluster.ClusterEvent.ReachableMember r -> observability.cluster("reachable", r.member().address().toString());
                case org.apache.pekko.cluster.ClusterEvent.MemberDowned d -> observability.cluster("downed", d.member().address().toString());
                case org.apache.pekko.cluster.ClusterEvent.MemberRemoved r -> observability.cluster("removed", r.member().address().toString());
                default -> { }
            }
            return Behaviors.same();
        }), "strata-member-watcher", org.apache.pekko.actor.typed.Props.empty());
        Cluster.get(system).subscriptions().tell(org.apache.pekko.cluster.typed.Subscribe.create(watcher,
                org.apache.pekko.cluster.ClusterEvent.ClusterDomainEvent.class));
    }

    // ---- timers ----

    private final java.util.concurrent.ScheduledExecutorService timerTicks = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "strata-timers");
        t.setDaemon(true);
        return t;
    });
    private final java.util.concurrent.atomic.AtomicBoolean polling = new java.util.concurrent.atomic.AtomicBoolean();

    /** Claim due timers of the types this node runs and deliver them, each with its own idempotency key. */
    private void pollTimers() {
        if (!polling.compareAndSet(false, true)) return;
        try {
            List<String> names;
            synchronized (types) { names = List.copyOf(types.keySet()); }
            if (names.isEmpty()) return;
            Config c = settings.config().getConfig("strata.timers");
            java.time.Instant now = java.time.Instant.now();
            var due = store.claimDue(names, now, c.getInt("batch"), node, now.plus(c.getDuration("claim-for")))
                    .toCompletableFuture().get(settings.callTimeout().toMillis(), TimeUnit.MILLISECONDS);
            for (var t : due) deliver(t);
        } catch (Exception e) {
            system.log().warn("Couldn't poll timers: {}", e.toString());
        } finally {
            polling.set(false);
        }
    }

    private void deliver(io.strata.spi.Timer t) {
        Registered<?> r;
        synchronized (types) { r = types.get(t.type()); }
        if (r == null) return;
        ref(r.type(), t.entityId()).withIdempotencyKey("timer/" + t.id()).callJson(t.command(), t.arg()).whenComplete((res, err) -> {
            Kind kind = err == null ? null : err instanceof StrataException se ? se.kind()
                    : err.getCause() instanceof StrataException se2 ? se2.kind() : Kind.UNAVAILABLE;
            if (kind == null || kind == Kind.FAILED || kind == Kind.INVALID_ARGUMENT || kind == Kind.NOT_FOUND) {
                // Delivered (a failure is the command's answer, kept under the key): the timer is done.
                if (kind != null) system.log().warn("Timer {} on {}/{}: {} failed: {}", t.id(), t.type(), t.entityId(), t.command(), err.getMessage());
                store.cancelTimer(t.id());
            } else {
                system.log().info("Timer {} on {}/{} will be retried: {}", t.id(), t.type(), t.entityId(), err.getMessage());
            }
        });
    }

    @Override
    public String schedule(EntityType<?> type, String id, java.time.Instant at, String command, Object arg) {
        type.command(command);
        String timerId = "t-" + java.util.UUID.randomUUID();
        join(store.schedule(new io.strata.spi.Timer(timerId, type.name(), id, command, arg == null ? null : codec.encode(arg), at)));
        return timerId;
    }

    @Override
    public String schedule(EntityType<?> type, String id, java.time.Duration delay, String command, Object arg) {
        return schedule(type, id, java.time.Instant.now().plus(delay), command, arg);
    }

    @Override
    public void cancel(String timerId) {
        join(store.cancelTimer(timerId));
    }

    private <T> T join(CompletionStage<T> s) {
        try {
            return s.toCompletableFuture().get(settings.callTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw new StrataException(Kind.UNAVAILABLE, "Timer store: " + e.getMessage(), e);
        }
    }

    private void awaitUp(Cluster cluster) {
        long deadline = System.nanoTime() + pekko.startupTimeout().toNanos();
        while (cluster.selfMember().status() != MemberStatus.up()) {
            if (System.nanoTime() > deadline) {
                close();
                throw new StrataException("Node didn't join a cluster within " + pekko.startupTimeout()
                        + " (strata.pekko.startup-timeout); cluster-mode = " + pekko.clusterMode());
            }
            try { Thread.sleep(pekko.startupPollInterval().toMillis()); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new StrataException("Interrupted while starting", e); }
        }
    }

    @Override
    public <S> void register(EntityType<S> type) {
        EntityTypeKey<Msg> key = EntityTypeKey.create(Msg.class, type.name());
        synchronized (types) {
            Registered<?> already = types.get(type.name());
            if (already != null && already.type() == type) return;
        }
        seal.apply(type);                                 // refuse unsealed entity code (strata.seal)
        // Services are looked up once; interface services of persistent entities are wrapped so
        // every call is recorded (a class can't be wrapped: its calls aren't recorded, and we say so).
        boolean recorded = type.durability(settings) == Durability.PERSISTENT;
        java.util.Set<Class<?>> requested = java.util.concurrent.ConcurrentHashMap.newKeySet();
        Services forType = new Services() {
            @Override
            public <T> java.util.Optional<T> find(Class<T> cls, String name) {
                requested.add(cls);
                // Strata's own: they record themselves (and only inside recorded invocations).
                if (cls == Ctx.class) return java.util.Optional.of(cls.cast(RuntimeCtx.INSTANCE));
                if (cls == Entities.class) return java.util.Optional.of(cls.cast(new RecordedEntities(PekkoStrataRuntime.this, codec)));
                return services.find(cls, name).map(svc -> {
                    if (!recorded) return svc;
                    if (cls.isInterface()) return Recording.wrap(cls, svc);
                    system.log().warn("{}: injected {} is a class, so its calls aren't recorded and may repeat after a crash; inject an interface",
                            type.name(), cls.getName());
                    return svc;
                });
            }
        };
        EntityType.Bound<S> check = type.bind(forType); // fail before registering if a service is missing
        if (!type.indexes().isEmpty() && type.durability(settings) != Durability.PERSISTENT) {
            throw new StrataException(Kind.INVALID_ARGUMENT, "Entity type \"" + type.name() + "\" has indexed fields but isn't persistent: only stored state can be queried");
        }
        // Commands may block (services, other entities) unless the entity only uses Ctx.
        boolean offThread = requested.stream().anyMatch(c -> c != Ctx.class);
        synchronized (types) {
            Registered<?> existing = types.putIfAbsent(type.name(), new Registered<>(type, key));
            if (existing != null) {
                if (existing.type() == type) return; // e.g. discovered and also declared as a Spring bean
                throw new StrataException("A different entity type named \"" + type.name() + "\" is already registered");
            }
        }
        // Indexed fields: the store keeps their values from now on (and fills them in for stored state).
        if (!type.indexes().isEmpty()) store.index(Index.of(type, codec));
        // Services were looked up once above; a missing one failed registration (and so startup).
        EntityType.Bound<S> bound = check;
        var deps = new EntityActor.Deps<>(codec, store, type.durability(settings), settings.passivateAfter(), pekko.stashCapacity(), observability, bound,
                commands, settings.config().getDuration("strata.durability.result-retention"), offThread,
                onDivergence().equals("abandon"));
        sharding.init(Entity.of(key, ctx -> EntityActor.create(type, ctx.getEntityId(), deps, ctx.getShard()))
                .withStopMessage(Stop.INSTANCE));
    }

    @Override
    public Collection<EntityType<?>> types() {
        synchronized (types) {
            return types.values().stream().<EntityType<?>>map(Registered::type).toList();
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public <S> EntityRef<S> ref(EntityType<S> type, String id) {
        Registered<?> r;
        synchronized (types) { r = types.get(type.name()); }
        if (r == null) throw new StrataException(Kind.NOT_FOUND, "Entity type \"" + type.name() + "\" isn't registered; call register() first");
        if (id == null || id.isBlank() || id.length() > settings.maxIdLength()) {
            throw new StrataException(Kind.INVALID_ARGUMENT, "Entity id must be 1-" + settings.maxIdLength() + " characters (strata.entity.max-id-length): " + id);
        }
        return new Ref<>((EntityType<S>) r.type(), id, sharding.entityRefFor(r.key(), id));
    }

    @Override
    @SuppressWarnings("unchecked")
    public <S> io.strata.Query<S> query(EntityType<S> type) {
        Registered<?> r;
        synchronized (types) { r = types.get(type.name()); }
        if (r == null) throw new StrataException(Kind.NOT_FOUND, "Entity type \"" + type.name() + "\" isn't registered; call register() first");
        EntityType<S> registered = (EntityType<S>) r.type();
        if (registered.indexes().isEmpty()) {
            throw new StrataException(Kind.INVALID_ARGUMENT, "Entity type \"" + type.name() + "\" has no indexed fields; mark fields @Indexed to query them");
        }
        Map<String, Index.Kind> fields = new LinkedHashMap<>();
        registered.indexes().forEach((name, javaType) -> fields.put(name, Index.Kind.of(javaType)));
        Config q = settings.config().getConfig("strata.query");
        return new io.strata.Query<>(type.name(), fields, q.getInt("default-limit"), q.getInt("max-limit"),
                iq -> store.query(type.name(), iq).thenApply(found -> found.stream()
                        .map(f -> new io.strata.Query.Match<>(f.id(), f.revision(), registered.decodeState(codec, f.state())))
                        .toList()));
    }

    @Override
    public StrataSettings settings() { return settings; }

    @Override
    public Services services() { return services; }

    @Override
    public Introspection introspection() { return introspection; }

    private final Introspection introspection = new Introspection() {
        @Override public String node() { return node; }
        @Override public java.time.Instant startedAt() { return startedAt; }
        @Override public Observability observability() { return observability; }
        @Override public StateStore store() { return store; }
        @Override public boolean ready() { return Cluster.get(system).selfMember().status() == MemberStatus.up(); }

        @Override
        public boolean live() {
            if (system.whenTerminated().isCompleted()) return false;
            MemberStatus s = Cluster.get(system).selfMember().status();
            return s != MemberStatus.down() && s != MemberStatus.removed();
        }

        @Override
        public CompletionStage<ClusterView> cluster() {
            var state = Cluster.get(system).state();
            var unreachable = new java.util.HashSet<org.apache.pekko.cluster.Member>();
            state.getUnreachable().forEach(unreachable::add);
            List<Member> members = new java.util.ArrayList<>();
            state.getMembers().forEach(m -> members.add(new Member(m.address().toString(), m.status().toString(),
                    java.util.Set.copyOf(m.getRoles()), !unreachable.contains(m), m.upNumber())));
            String oldest = members.stream().filter(mm -> mm.status().equals("Up") || mm.status().equals("Leaving"))
                    .min(java.util.Comparator.comparingInt(Member::upNumber)).map(Member::address).orElse(null);
            String leader = state.getLeader() == null ? null : state.getLeader().toString();
            List<Registered<?>> regs;
            synchronized (types) { regs = List.copyOf(types.values()); }
            Map<String, Map<String, Integer>> byType = new java.util.concurrent.ConcurrentHashMap<>();
            var asks = regs.stream().map(r -> AskPattern.<org.apache.pekko.cluster.sharding.typed.ClusterShardingQuery, org.apache.pekko.cluster.sharding.ShardRegion.ClusterShardingStats>ask(
                            sharding.shardState(),
                            replyTo -> new org.apache.pekko.cluster.sharding.typed.GetClusterShardingStats(r.key(), settings.callTimeout(), replyTo),
                            settings.callTimeout(), system.scheduler())
                    .thenAccept(stats -> {
                        Map<String, Integer> perNode = new java.util.TreeMap<>();
                        stats.getRegions().forEach((address, region) ->
                                perNode.put(address.toString(), region.getStats().values().stream().mapToInt(v -> ((Number) v).intValue()).sum()));
                        byType.put(r.type().name(), perNode);
                    }).toCompletableFuture())
                    .toArray(java.util.concurrent.CompletableFuture[]::new);
            Config sbr = settings.config().getConfig("strata.pekko.split-brain");
            String strategy = sbr.getString("strategy");
            String leaseName = strategy.equals("lease-majority") ? pekko.systemName() + "-pekko-sbr" : null;
            var holder = leaseName == null ? java.util.concurrent.CompletableFuture.completedFuture(java.util.Optional.<String>empty())
                    : store.leaseHolder(leaseName).toCompletableFuture().exceptionally(e -> java.util.Optional.empty());
            String tls = settings.config().getString("strata.pekko.tls.mode");
            String stableAfter = sbr.getDuration("stable-after").toSeconds() + "s";
            return java.util.concurrent.CompletableFuture.allOf(asks).thenCombine(holder, (v, h) -> new ClusterView(node, leader, oldest, members,
                    new java.util.TreeMap<>(byType), tls, new SplitBrain(strategy, stableAfter, leaseName, h.orElse(null))));
        }
    };

    /** The node's actor system, for modules built on Pekko (e.g. strata-http). */
    public ActorSystem<Void> actorSystem() { return system; }

    @Override
    public void closeWith(AutoCloseable resource) { closeWith.push(resource); }

    @Override
    public void close() {
        timerTicks.shutdownNow();
        STORES.remove(system.classicSystem());
        for (AutoCloseable r; (r = closeWith.poll()) != null; ) {
            try { r.close(); } catch (Exception e) { system.log().warn("Couldn't close {}", r, e); }
        }
        system.terminate();
        try {
            system.getWhenTerminated().toCompletableFuture().get(pekko.startupTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            // Terminating anyway; the store and executor are closed below.
        } finally {
            commands.shutdownNow();
            store.close();
            io.close();
        }
    }

    private final class Ref<S> implements EntityRef<S> {
        private final EntityType<S> type;
        private final String id;
        private final org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef<Msg> target;
        private final String key;

        Ref(EntityType<S> type, String id, org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef<Msg> target) {
            this(type, id, target, null);
        }

        private Ref(EntityType<S> type, String id, org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef<Msg> target, String key) {
            this.type = type; this.id = id; this.target = target; this.key = key;
        }

        @Override
        public EntityRef<S> withIdempotencyKey(String key) {
            int max = settings.config().getInt("strata.durability.max-key-length");
            if (key == null || key.isBlank() || key.length() > max) {
                throw new StrataException(Kind.INVALID_ARGUMENT, "An idempotency key must be 1-" + max + " characters (strata.durability.max-key-length)");
            }
            return new Ref<>(type, id, target, key);
        }

        @Override public String id() { return id; }

        @Override
        public <R> CompletionStage<R> call(String command, Class<R> resultType) {
            return call(command, null, resultType);
        }

        @Override
        public <R> CompletionStage<R> call(String command, Object arg, Class<R> resultType) {
            byte[] encoded = arg == null ? null : codec.encode(arg);
            return ask(replyTo -> new Invoke(command, encoded, key, replyTo), resultType);
        }

        @Override
        public <R> CompletionStage<R> call(String command, Object arg, TypeRef<R> resultType) {
            byte[] encoded = arg == null ? null : codec.encode(arg);
            return ask(replyTo -> new Invoke(command, encoded, key, replyTo), resultType.type());
        }

        @Override
        public CompletionStage<byte[]> callJson(String command, byte[] jsonArg) {
            return askRaw(replyTo -> new Invoke(command, jsonArg, key, replyTo));
        }

        @Override
        public CompletionStage<S> state() {
            return ask(GetState::new, type.stateType());
        }

        private <R> CompletionStage<R> ask(Function<org.apache.pekko.actor.typed.ActorRef<Result>, Msg> msg, Type resultType) {
            return askRaw(msg).thenApply(bytes -> codec.decode(bytes, resultType));
        }

        private CompletionStage<byte[]> askRaw(Function<org.apache.pekko.actor.typed.ActorRef<Result>, Msg> msg) {
            CompletionStage<Result> reply = AskPattern.ask(target, msg::apply, settings.callTimeout(), system.scheduler());
            return reply.handle((r, failure) -> {
                if (failure != null) {
                    Throwable cause = failure instanceof java.util.concurrent.CompletionException ce && ce.getCause() != null ? ce.getCause() : failure;
                    if (cause instanceof TimeoutException) {
                        throw new StrataException(Kind.UNAVAILABLE, type.name() + "/" + id + " didn't answer within "
                                + settings.callTimeout() + " (strata.call-timeout)", cause);
                    }
                    throw new StrataException(Kind.UNAVAILABLE, type.name() + "/" + id + ": " + cause.getMessage(), cause);
                }
                if (r.error() != null) throw new StrataException(Kind.parse(r.errorKind()), r.error());
                return r.value();
            });
        }
    }

    /** Registered with ServiceLoader; selected by strata.runtime.backend = "pekko". */
    public static final class Provider implements RuntimeProvider {
        @Override public String backend() { return "pekko"; }
        @Override public StrataRuntime start(StrataSettings settings, Services services) { return new PekkoStrataRuntime(settings, services); }
    }
}
