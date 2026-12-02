package io.strata;

import java.util.Collection;

/** A running Strata node. Register entity types, then get refs to entities by id. */
public interface StrataRuntime extends Entities, AutoCloseable {
    /** Register an entity type. Registering the same instance again does nothing. */
    <S> void register(EntityType<S> type);

    /** The registered entity types, in registration order. */
    Collection<EntityType<?>> types();

    @Override
    <S> EntityRef<S> ref(EntityType<S> type, String id);

    /**
     * A query over a registered type's indexed fields ({@link io.strata.annotation.Indexed}).
     * Throws if the type isn't registered or has no indexed fields.
     */
    <S> Query<S> query(EntityType<S> type);

    /** As {@link #query(EntityType)}, for the registered type whose state is {@code stateType} (an {@code @Entity} class). */
    default <S> Query<S> query(Class<S> stateType) {
        for (EntityType<?> t : types()) {
            if (t.stateType() == stateType) {
                @SuppressWarnings("unchecked") EntityType<S> typed = (EntityType<S>) t;
                return query(typed);
            }
        }
        throw new IllegalArgumentException(stateType.getName() + " isn't a registered entity type");
    }

    StrataSettings settings();

    /** Where entities' {@code @Inject} fields come from. */
    Services services();

    /** Metrics, events, the cluster view and the store, for management tools. */
    io.strata.management.Introspection introspection();

    /** Close {@code resource} when the runtime closes (before the runtime itself), e.g. an HTTP server. */
    void closeWith(AutoCloseable resource);

    /** Stop gracefully: entities finish their current command and hand over. */
    @Override
    void close();
}
