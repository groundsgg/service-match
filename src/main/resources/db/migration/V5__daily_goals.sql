-- Add new versions with a future UTC date. Earlier versions remain available
-- to the writer when a regional result is delivered after midnight.
CREATE TABLE daily_goal_definition (
    game_id text NOT NULL,
    effective_from date NOT NULL,
    text_key text NOT NULL,
    target integer NOT NULL CHECK (target > 0),
    xp integer NOT NULL CHECK (xp > 0),
    PRIMARY KEY (game_id, effective_from)
);

INSERT INTO daily_goal_definition VALUES
    ('bedwars', DATE '1970-01-01', 'complete_rounds', 3, 150),
    ('duel', DATE '1970-01-01', 'win_duels', 2, 100);

-- match_record's atomic close guards every contribution against replay.
CREATE TABLE daily_goal_progress (
    player_id uuid NOT NULL,
    goal_day date NOT NULL,
    game_id text NOT NULL,
    progress integer NOT NULL CHECK (progress > 0),
    PRIMARY KEY (player_id, goal_day, game_id)
);

-- Append-only XP ledger. The balance is the sum of the player's entries.
CREATE TABLE daily_goal_xp (
    player_id uuid NOT NULL,
    goal_day date NOT NULL,
    game_id text NOT NULL,
    xp integer NOT NULL CHECK (xp > 0),
    match_id uuid NOT NULL,
    credited_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (player_id, goal_day, game_id)
);
