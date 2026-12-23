"""Which feed, if any, one attachment belongs to.

An attachment loads only when one feed claims it and Exchange did not
judge the sender spoofed."""

import fnmatch
from collections.abc import Sequence
from typing import Literal, NamedTuple

from sharkninja.vendor_email import _constants, _feeds, _graph

Action = Literal["load", "quarantine", "ignore"]


class Decision(NamedTuple):
    """What becomes of one attachment."""

    # Load it, quarantine it, or leave it alone.
    action: Action
    # Why, for logs and the manifest.
    reason: str
    # The one feed that claims it, when loading.
    feed: _feeds.Feed | None = None
    # The feed alias that routed it. Empty for sender routing.
    alias: str = ""
    # The feeds that a quarantined attachment was meant for.
    candidates: tuple[str, ...] = ()
    # Whether the quarantine job may pick one candidate by the file's
    # content: the vendor's own file whose name settled nothing.
    resolvable: bool = False


def decide(
    message: _graph.Message,
    attachment: _graph.Attachment,
    feeds: Sequence[_feeds.Feed],
) -> Decision:
    """The routing decision for one attachment of one message."""
    if ignored_part(attachment, feeds):
        return Decision("ignore", "an inline part or image matching no feed")
    aliases = plus_aliases(message.recipients)
    if not _known(feeds, aliases):
        routed = [
            feed
            for feed in feeds
            if not feed.aliases
            and any(sender_matches(message.sender, s) for s in feed.senders)
        ]
        if routed:
            return _by_sender(message, attachment, routed, feeds)
    if not aliases:
        return Decision("ignore", "no alias")
    return _by_alias(message, attachment, aliases, feeds)


def plus_aliases(recipients: Sequence[str]) -> tuple[str, ...]:
    """Every `smarketing+<tag>@sharkninja.com` among the recipients,
    compared as whole lower-case addresses, never as substrings."""
    return tuple(
        sorted(
            {
                address.lower()
                for address in recipients
                if address.lower().startswith(_constants.ALIAS_PREFIX)
                and address.lower().endswith(_constants.ALIAS_DOMAIN)
            }
        )
    )


def ignored_part(
    attachment: _graph.Attachment, feeds: Sequence[_feeds.Feed]
) -> bool:
    """Whether an attachment is inline or an image, and no feed's pattern
    takes it."""
    is_image = attachment.content_type.startswith("image/")
    # An attached message is never ignored: routing quarantines it.
    return (
        attachment.is_file
        and (attachment.is_inline or is_image)
        and not _named_like_a_report(attachment, feeds)
    )


def ignored_beside_report(
    attachment: _graph.Attachment,
    scope: Sequence[_feeds.Feed],
    feeds: Sequence[_feeds.Feed],
) -> bool:
    """Whether an attachment is a non-data file that a vendor of `scope`
    sends beside its report, and that no feed's pattern takes."""
    name = attachment.clean_name.lower()
    # An attached message is never ignored: routing quarantines it.
    return (
        attachment.is_file
        and any(
            fnmatch.fnmatchcase(name, glob)
            for feed in scope
            for glob in feed.ignored_globs
        )
        and not _named_like_a_report(attachment, feeds)
    )


def sender_matches(sender: str, allowed: str) -> bool:
    """Whether an address is the vendor's, not only similar to it.

    An `@domain` pattern is anchored at the `@`: `acme.example.evil` fails."""
    address = sender.lower()
    if allowed.startswith("@"):
        return address.endswith(allowed)
    return address == allowed


def named_foreign(feed: _feeds.Feed, name: str) -> bool:
    """Whether the name is another site's report to this feed."""
    lowered = name.lower()
    return any(
        fnmatch.fnmatchcase(lowered, glob) for glob in feed.foreign_globs
    )


def _by_alias(
    message: _graph.Message,
    attachment: _graph.Attachment,
    aliases: tuple[str, ...],
    feeds: Sequence[_feeds.Feed],
) -> Decision:
    """What becomes of an attachment on mail carrying a plus-alias that
    no sender-routed feed took."""
    vendors = [
        feed
        for feed in feeds
        if set(feed.aliases) & set(aliases)
        and any(sender_matches(message.sender, s) for s in feed.senders)
    ]
    alias = _routing_alias(aliases, vendors or feeds)
    if not attachment.is_file:
        return Decision(
            "quarantine",
            "an attached message rather than a file",
            alias=alias,
            candidates=tuple(feed.feed_id for feed in vendors),
        )
    claimants = [
        feed
        for feed in feeds
        if _claims(feed, message.sender, aliases, attachment)
    ]
    if claimants:
        return _claimed(message, attachment, aliases, claimants)
    if ignored_beside_report(attachment, vendors, feeds):
        return _beside(vendors, attachment, aliases)
    return Decision(
        "quarantine",
        _why_unclaimed(feeds, message.sender, aliases, attachment),
        alias=alias,
        candidates=tuple(feed.feed_id for feed in vendors),
        resolvable=bool(vendors)
        and _content_may_decide(message, attachment, vendors),
    )


def _by_sender(
    message: _graph.Message,
    attachment: _graph.Attachment,
    routed: Sequence[_feeds.Feed],
    feeds: Sequence[_feeds.Feed],
) -> Decision:
    """What becomes of an attachment on mail with no feed alias, from a
    sender-routed feed's sender. The sender stands in for the alias."""
    if not attachment.is_file:
        return Decision(
            "quarantine",
            "an attached message rather than a file",
            candidates=tuple(feed.feed_id for feed in routed),
        )
    claimants = [
        feed for feed in routed if _named_for(feed, attachment, message.sender)
    ]
    if claimants:
        return _claimed(message, attachment, (), claimants)
    if ignored_beside_report(attachment, routed, feeds):
        return _beside(routed, attachment, ())
    # The sender's alias feeds are candidates too: a report of theirs sent
    # without its alias must not pass for a sender-routed twin.
    siblings = [
        feed
        for feed in feeds
        if feed.aliases
        and any(sender_matches(message.sender, s) for s in feed.senders)
    ]
    candidates = [*routed, *siblings]
    return Decision(
        "quarantine",
        f"{', '.join(feed.feed_id for feed in routed)}: name does not match",
        candidates=tuple(feed.feed_id for feed in candidates),
        # An unused alias is a mistake, not a route. Check only the routed
        # feeds' foreign names: a sibling's would hold every renamed report.
        resolvable=not plus_aliases(message.recipients)
        and _content_may_decide(message, attachment, routed),
    )


def _claimed(
    message: _graph.Message,
    attachment: _graph.Attachment,
    aliases: tuple[str, ...],
    claimants: Sequence[_feeds.Feed],
) -> Decision:
    """What becomes of an attachment that feeds claim: it loads only when
    exactly one does and Exchange did not judge the sender spoofed."""
    candidates = tuple(feed.feed_id for feed in claimants)
    label = _routing_alias(aliases, claimants)
    if message.authentication_failed:
        return Decision(
            "quarantine",
            "Exchange judged the sender spoofed (compauth=fail)",
            alias=label,
            candidates=candidates,
        )
    if len(claimants) > 1:
        return Decision(
            "quarantine",
            f"matches {len(claimants)} feeds",
            alias=label,
            candidates=candidates,
            resolvable=_content_may_decide(message, attachment, claimants),
        )
    feed = claimants[0]
    return Decision(
        "load", "matched", feed=feed, alias=_routing_alias(aliases, [feed])
    )


def _beside(
    vendors: Sequence[_feeds.Feed],
    attachment: _graph.Attachment,
    aliases: tuple[str, ...],
) -> Decision:
    """The ignore decision for a file sent beside a report, naming the
    feed whose ignored pattern takes it and that feed's alias."""
    name = attachment.clean_name.lower()
    feed = next(
        feed
        for feed in vendors
        if any(fnmatch.fnmatchcase(name, g) for g in feed.ignored_globs)
    )
    return Decision(
        "ignore",
        f"a file {feed.feed_id} sends beside its report",
        alias=_routing_alias(aliases, [feed]),
    )


def _content_may_decide(
    message: _graph.Message,
    attachment: _graph.Attachment,
    candidates: Sequence[_feeds.Feed],
) -> bool:
    """Whether content may decide: authenticated sender, a name that is not
    another site's, and no `sender_globs` refusal."""
    return not message.authentication_failed and not any(
        named_foreign(feed, attachment.clean_name)
        or sender_refused(feed, attachment.clean_name, message.sender)
        for feed in candidates
    )


def sender_refused(feed: _feeds.Feed, name: str, sender: str) -> bool:
    """Whether a `sender_globs` rule takes the name but not the sender."""
    name = name.lower()
    return any(
        fnmatch.fnmatchcase(name, glob)
        and not any(sender_matches(sender, s) for s in senders)
        for glob, senders in feed.sender_globs
    )


def _named_like_a_report(
    attachment: _graph.Attachment, feeds: Sequence[_feeds.Feed]
) -> bool:
    """Whether any feed's attachment pattern takes the name."""
    return any(_named_for(feed, attachment) for feed in feeds)


def _named_for(
    feed: _feeds.Feed,
    attachment: _graph.Attachment,
    sender: str | None = None,
) -> bool:
    """Whether a pattern of the feed takes the name, and the name is not
    another site's report. With a `sender`, `sender_globs` also apply."""
    name = attachment.clean_name.lower()
    return (
        any(fnmatch.fnmatchcase(name, glob) for glob in feed.attachment_globs)
        and not named_foreign(feed, name)
        and not (
            sender is not None
            and sender_refused(feed, attachment.clean_name, sender)
        )
    )


def _claims(
    feed: _feeds.Feed,
    sender: str,
    aliases: tuple[str, ...],
    attachment: _graph.Attachment,
) -> bool:
    """Whether an alias feed claims an attachment on all three tests."""
    return (
        bool(set(feed.aliases) & set(aliases))
        and any(sender_matches(sender, allowed) for allowed in feed.senders)
        and _named_for(feed, attachment, sender)
    )


def _routing_alias(
    aliases: tuple[str, ...], feeds: Sequence[_feeds.Feed]
) -> str:
    """The first alias that one of `feeds` uses, else the first alias."""
    return next(
        (alias for alias in aliases if any(alias in f.aliases for f in feeds)),
        aliases[0] if aliases else "",
    )


def _known(feeds: Sequence[_feeds.Feed], aliases: tuple[str, ...]) -> bool:
    """Whether any alias is a feed's, which puts the message under alias
    routing rather than sender routing."""
    return any(set(feed.aliases) & set(aliases) for feed in feeds)


def _why_unclaimed(
    feeds: Sequence[_feeds.Feed],
    sender: str,
    aliases: tuple[str, ...],
    attachment: _graph.Attachment,
) -> str:
    """Which test an unclaimed attachment failed first."""
    on_alias = [feed for feed in feeds if set(feed.aliases) & set(aliases)]
    if not on_alias:
        return f"no feed uses {', '.join(aliases)}"
    if not any(
        sender_matches(sender, allowed)
        for feed in on_alias
        for allowed in feed.senders
    ):
        return f"sender {sender} is not expected on {', '.join(aliases)}"
    if any(
        sender_refused(feed, attachment.clean_name, sender)
        for feed in on_alias
    ):
        return f"sender {sender} may not send {attachment.clean_name}"
    return "the attachment name matches no feed's pattern"
