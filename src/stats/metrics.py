import pandas as pd

from src.config.constants import TIMEZONE


def calculate_fun_metric(
    chat_df: pd.DataFrame,
    reactions_df: pd.DataFrame,
    group_col: str = "final_username",
    reactions_group_col: str = "reacted_to_username",
) -> pd.DataFrame:
    """Calculates the ratio of received reactions to sent messages per group."""
    reactions_received_counts = reactions_df.groupby(reactions_group_col).size().reset_index(name="reaction_count")
    message_counts = chat_df.groupby(group_col).size().reset_index(name="message_count")
    message_counts = message_counts[message_counts["message_count"] > 0]

    merged_df = reactions_received_counts.merge(message_counts, left_on=reactions_group_col, right_on=group_col, how="inner").fillna(0)
    merged_df["ratio"] = (merged_df["reaction_count"] / merged_df["message_count"]).round(2)
    return merged_df[[group_col, "ratio"]].copy().sort_values("ratio", ascending=False)


def calculate_wholesome_metric(reactions_df: pd.DataFrame) -> pd.DataFrame:
    """Calculates the ratio of given reactions to received reactions per user."""
    reactions_received_counts = reactions_df.groupby("reacted_to_username").size().reset_index(name="reactions_received_count")
    reactions_given_counts = reactions_df.groupby("reacting_username").size().reset_index(name="reactions_given_count")
    reactions_received_counts = reactions_received_counts[reactions_received_counts["reactions_received_count"] > 0]

    merged_df = reactions_received_counts.merge(
        reactions_given_counts, left_on="reacted_to_username", right_on="reacting_username", how="inner"
    ).fillna(0)
    merged_df["ratio"] = (merged_df["reactions_given_count"] / merged_df["reactions_received_count"]).round(2)
    return merged_df[["reacting_username", "ratio"]].copy().sort_values("ratio", ascending=False)


def calculate_monologue_index_metric_periodized(
    chat_df: pd.DataFrame,
    frequency: str = "D",
    group_col: str = "final_username",
) -> pd.DataFrame:
    """Calculates periodized and accumulated word-to-message monologue index per group."""
    columns = [
        "period",
        group_col,
        "word_count",
        "message_count",
        "word_count_acc",
        "message_count_acc",
        "monologue_index_periodized",
        "monologue_index_acc",
    ]
    if chat_df.empty:
        empty_df = pd.DataFrame(columns=columns)
        empty_df["period"] = pd.Series(dtype=f"datetime64[ns, {TIMEZONE}]")
        return empty_df

    df = chat_df.copy()
    df["period"] = df["timestamp"].dt.to_period(frequency)
    df = df.sort_values("timestamp")

    df["word_count"] = df["text"].apply(lambda x: len(str(x).split()))
    user_stats = df.groupby(["period", group_col]).agg(word_count=("word_count", "sum"), message_count=("text", "size")).reset_index()
    user_stats[["word_count", "message_count"]] = user_stats[["word_count", "message_count"]].astype("int64")

    user_stats["word_count_acc"] = user_stats.groupby(group_col)["word_count"].cumsum()
    user_stats["message_count_acc"] = user_stats.groupby(group_col)["message_count"].cumsum()

    user_stats["monologue_index_periodized"] = (user_stats["word_count"] / user_stats["message_count"]).round(2)
    user_stats["monologue_index_acc"] = (user_stats["word_count_acc"] / user_stats["message_count_acc"]).round(2)

    user_stats["period"] = user_stats["period"].dt.to_timestamp()
    user_stats["temp_period"] = user_stats["period"]
    user_stats.index = user_stats["temp_period"]
    user_stats["period"] = pd.to_datetime(user_stats["period"]).dt.tz_localize(TIMEZONE)
    return user_stats.reset_index(drop=True)


def calculate_fun_metric_periodized(
    chat_df: pd.DataFrame,
    reactions_df: pd.DataFrame,
    frequency: str = "D",
    group_col: str = "final_username",
    reactions_group_col: str = "reacted_to_username",
) -> pd.DataFrame:
    """Calculates periodized reaction-to-message ratio per group, including 0-reaction periods."""
    columns = ["period", group_col, "message_count", "reaction_count", "ratio"]
    if chat_df.empty:
        return pd.DataFrame(columns=columns)

    c_df = chat_df.copy()
    c_df["period"] = c_df["timestamp"].dt.to_period(frequency)
    message_counts = c_df.groupby(["period", group_col]).size().reset_index(name="message_count")

    if reactions_df.empty:
        merged_df = message_counts.copy()
        merged_df["reaction_count"] = 0
    else:
        r_df = reactions_df.copy()
        r_df["period"] = r_df["timestamp"].dt.to_period(frequency)
        reaction_counts = r_df.groupby(["period", reactions_group_col]).size().reset_index(name="reaction_count")
        merged_df = pd.merge(
            message_counts,
            reaction_counts,
            left_on=["period", group_col],
            right_on=["period", reactions_group_col],
            how="left",
        )
        merged_df["reaction_count"] = merged_df["reaction_count"].fillna(0)

    merged_df[["message_count", "reaction_count"]] = merged_df[["message_count", "reaction_count"]].astype("int64")
    merged_df["ratio"] = (merged_df["reaction_count"] / merged_df["message_count"]).round(2)
    return merged_df[columns].sort_values(["period", "ratio"], ascending=[True, False])


def filter_active_users_by_messages(
    df: pd.DataFrame,
    grouping_col: str = "final_username",
    count_col: str = "message_count",
    min_floor: int = 10,
    share: float = 0.005,
) -> tuple[pd.DataFrame, int]:
    """Filter out low-activity users below max(min_floor, share * total_messages), with fallback if all fail."""
    if df.empty or grouping_col not in df.columns or count_col not in df.columns:
        return df, 0

    user_totals = df.groupby(grouping_col)[count_col].sum()
    total_messages = int(user_totals.sum())
    threshold = max(min_floor, int(total_messages * share))

    eligible = user_totals[user_totals >= threshold].index
    if len(eligible) == 0 or len(eligible) == len(user_totals):
        return df, 0

    return df[df[grouping_col].isin(eligible)].copy(), threshold
