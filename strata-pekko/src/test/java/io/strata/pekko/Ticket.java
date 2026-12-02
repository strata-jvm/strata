package io.strata.pekko;

import io.strata.Ctx;
import io.strata.annotation.Command;
import io.strata.annotation.Entity;
import io.strata.annotation.Indexed;
import io.strata.annotation.Inject;
import io.strata.annotation.Query;

import java.time.Duration;
import java.time.Instant;

/** A support ticket, for queries over indexed fields. */
@Entity(durability = "persistent")
public class Ticket {
    public enum Status { NEW, OPEN, CLOSED }

    @Indexed private Status status = Status.NEW;
    @Indexed private String team;
    @Indexed private Instant due;
    private String title;   // not indexed

    @Inject Ctx ctx;

    @Command
    public Status open(String team, String title, Duration within) {
        this.team = team;
        this.title = title;
        this.due = ctx.now().plus(within);
        status = Status.OPEN;
        return status;
    }

    @Command
    public Status close() {
        status = Status.CLOSED;
        return status;
    }

    @Query
    public String title() { return title; }

    public Status status() { return status; }

    public String team() { return team; }
}
