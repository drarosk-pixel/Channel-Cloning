"""Clone a Telegram group's visible history using its member's MTProto client."""
import asyncio
import copy
import json
import re
from urllib.parse import parse_qsl, urlencode, urlsplit

from telethon import functions, types, utils
from telethon.errors import BroadcastPublicVotersForbiddenError, FloodWaitError, MessageNotModifiedError, RPCError
from telethon.helpers import add_surrogate, del_surrogate


class GroupLinks:
    def __init__(self, source, destination, invite, source_invite=None):
        self.source_id = str(source.id)
        self.names = {name.lower() for name in [getattr(source, 'username', None)] +
                      [u.username for u in getattr(source, 'usernames', None) or []]
                      if name}
        self.base = f'https://t.me/c/{destination.id}'
        self.invite = invite
        self.invite_hash = (source_invite or '').rstrip('/').rsplit('/', 1)[-1].lstrip('+')
        self.ids = {}

    def resolve(self, url):
        """Return (replacement, pending). Unknown message IDs temporarily open the clone."""
        try:
            u = urlsplit(url if '://' in url else 'https://' + url)
        except ValueError:
            return url, False
        path = u.path.strip('/').split('/')
        query = dict(parse_qsl(u.query, keep_blank_values=True))
        if u.scheme == 'tg':
            if u.netloc == 'resolve' and query.pop('domain', '').lower() in self.names:
                path = [query.pop('post')] if 'post' in query else []
            elif u.netloc == 'privatepost' and query.pop('channel', '') == self.source_id:
                path = [query.pop('post')] if 'post' in query else []
            elif u.netloc == 'join' and self.invite_hash and query.get('invite') == self.invite_hash:
                return self.invite, False
            else:
                return url, False
        elif u.scheme in ('http', 'https') and u.netloc.lower() in ('t.me', 'telegram.me', 'www.t.me', 'www.telegram.me'):
            if path[0] == 's':
                path = path[1:]
            if path[:2] == ['c', self.source_id]:
                path = path[2:]
            elif path and path[0].lower() in self.names:
                path = path[1:]
            elif self.invite_hash and path in (['+' + self.invite_hash], ['joinchat', self.invite_hash]):
                return self.invite, False
            else:
                return url, False
        else:
            return url, False
        if not path:
            return self.invite, False
        if len(path) > 2 or not all(re.fullmatch(r'[0-9]{1,12}', p) for p in path):
            return self.invite, False
        mapped = [self.ids.get(int(p)) for p in path]
        if None in mapped:
            return self.invite, True
        for key in ('thread', 'topic', 'comment'):
            if key in query:
                value = query[key]
                if not re.fullmatch(r'[0-9]{1,12}', value) or int(value) not in self.ids:
                    return self.invite, True
                query[key] = str(self.ids[int(value)])
        result = self.base + '/' + '/'.join(map(str, mapped))
        return result + ('?' + urlencode(query) if query else ''), False

    def rewrite(self, text, entities):
        # Telegram measures all entity ranges in UTF-16 units, even on Python.
        units = add_surrogate(text)
        output = copy.deepcopy(entities or [])
        replacements = []
        pending = False
        for entity in output:
            if isinstance(entity, types.MessageEntityTextUrl):
                entity.url, missing = self.resolve(entity.url)
            elif isinstance(entity, types.MessageEntityUrl):
                start, end = entity.offset, entity.offset + entity.length
                original = del_surrogate(units[start:end])
                target, missing = self.resolve(original)
                if target != original:
                    replacements.append((start, end, add_surrogate(target)))
            else:
                continue
            pending |= missing
        for start, end, replacement in sorted(replacements, reverse=True):
            units = units[:start] + replacement + units[end:]
            delta = len(replacement) - (end - start)
            def shift(offset):
                if offset >= end:
                    return offset + delta
                return min(offset, start + len(replacement)) if offset > start else offset
            for e in output:
                left, right = e.offset, e.offset + e.length
                e.offset = shift(left)
                e.length = shift(right) - e.offset
        return del_surrogate(units), [e for e in output if e.length], pending


def caption(message):
    text = message.message or ''
    entities = list(message.entities or [])
    # An ordinary account can reproduce URL buttons as clickable labels.
    for row in getattr(message.reply_markup, 'rows', []):
        for button in row.buttons:
            url = getattr(button, 'url', None)
            if url and button.text:
                text += '\n' if text else ''
                entities.append(types.MessageEntityTextUrl(
                    len(add_surrogate(text)), len(add_surrogate(button.text)), url))
                text += button.text
    return text, entities


class PollUnavailable(Exception):
    """This account cannot reproduce the poll with its original answer key."""


def load_quiz_bank(data):
    """Index independently supplied quiz definitions by their source positions."""
    rows = json.loads(data.decode('utf-8-sig'))
    if not isinstance(rows, list) or not rows:
        raise ValueError("Use a JSON array with at least one question.")
    bank = {}
    for number, row in enumerate(rows, 1):
        prefix = f"Question {number}"
        if not isinstance(row, dict):
            raise ValueError(f"{prefix}: expected a question object.")
        mid = row.get('message_id')
        if type(mid) is not int or mid <= 0 or mid in bank:
            raise ValueError(f"{prefix}: message_id must be a unique positive integer.")
        question, options = row.get('question'), row.get('options')
        correct, explanation = row.get('correct'), row.get('explanation', '')
        if not isinstance(question, str) or not question.strip() or len(question) > 300:
            raise ValueError(f"{prefix}: question must contain 1 to 300 characters.")
        if not isinstance(options, list) or not 2 <= len(options) <= 10:
            raise ValueError(f"{prefix}: supply 2 to 10 options in display order.")
        if any(not isinstance(o, str) or not o.strip() or len(o) > 100 for o in options):
            raise ValueError(f"{prefix}: each option must contain 1 to 100 characters.")
        if type(correct) is not int or not 1 <= correct <= len(options):
            raise ValueError(f"{prefix}: correct must be the option number, starting at 1.")
        if not isinstance(explanation, str) or len(explanation) > 200:
            raise ValueError(f"{prefix}: explanation must be text up to 200 characters.")
        answers = [types.PollAnswer(types.TextWithEntities(o, []), bytes([i]))
                   for i, o in enumerate(options)]
        poll = types.Poll(id=0, hash=0, question=types.TextWithEntities(question, []),
                          answers=answers, quiz=True, public_voters=False)
        bank[mid] = types.InputMediaPoll(poll=poll, correct_answers=[correct - 1],
                                         solution=explanation or None,
                                         solution_entities=[] if explanation else None)
    return bank


def check_protected_poll(message, *, source_creator):
    if not (source_creator or getattr(message, 'out', False)):
        raise PollUnavailable(f"Source message {message.id} is a protected poll. "
                              "Attach a quiz JSON file with the original questions, options and answer key to /group.")
    media = message.media
    if media.poll.quiz and not any(r.correct for r in media.results.results or []):
        raise PollUnavailable(f"Telegram has hidden the answer key for protected quiz {message.id}.")


async def copy_poll(client, dst, message, links, target, reply, *, allow_forward=True):
    media = message.media
    poll = copy.deepcopy(media.poll)
    changed = missing = False
    solution = media.results.solution or ''
    entities = media.results.solution_entities or []
    if links:
        for field in [poll.question] + [answer.text for answer in poll.answers]:
            text, rewritten, pending = links.rewrite(field.text, field.entities)
            changed |= (text, rewritten) != (field.text, field.entities or [])
            missing |= pending
            field.text, field.entities = text, rewritten
        text, rewritten, pending = links.rewrite(solution, entities)
        changed |= (text, rewritten) != (solution, entities)
        missing |= pending
        solution, entities = text, rewritten
    correct = {r.option for r in media.results.results or [] if r.correct}
    answers = [i for i, a in enumerate(poll.answers) if a.option in correct]
    if allow_forward and not changed:
        try:
            sent = await client.forward_messages(dst, message, top_msg_id=target if target != 1 else None)
        except BroadcastPublicVotersForbiddenError:
            # An eligible public-voter poll can instead be sent as a fresh poll.
            pass
        else:
            if not isinstance(getattr(sent, 'media', None), types.MessageMediaPoll):
                raise PollUnavailable("Telegram did not return a native poll.")
            return sent, False
    if poll.quiz and not answers:
        raise PollUnavailable("Telegram has hidden the correct answer for this quiz.")
    poll.id = poll.hash = 0
    poll.creator = None
    if poll.closed:
        poll.close_date = poll.close_period = None
    attached = getattr(media, 'attached_media', None)
    explanation = getattr(media.results, 'solution_media', None)
    new_poll = types.InputMediaPoll(
        poll, correct_answers=answers or None, solution=solution or None,
        solution_entities=entities if solution else None,
        attached_media=utils.get_input_media(attached) if attached else None,
        solution_media=utils.get_input_media(explanation) if explanation else None)
    return await client.send_file(dst, new_poll, reply_to=reply), missing


async def batches(client, source, last):
    batch = []
    async for message in client.iter_messages(source, reverse=True, max_id=last + 1):
        if batch and (not message.grouped_id or message.grouped_id != batch[0].grouped_id):
            yield batch
            batch = []
        if not message.action:
            batch.append(message)
    if batch:
        yield batch


async def clone_group(client, src, topics_fn, job, notice, error, flood, transfer, options):
    async def call(operation):
        while True:
            if job['stop']:
                raise CloneStopped()
            try:
                return await operation()
            except FloodWaitError as exc:
                await flood(exc)

    forum = bool(getattr(src, 'forum', False))
    info = await client(functions.channels.GetFullChannelRequest(src) if isinstance(src, types.Channel)
                        else functions.messages.GetFullChatRequest(src.id))
    info = info.full_chat
    topics = await topics_fn(client, src, details=True) if forum else []
    latest = await client.get_messages(src, limit=1)
    last = latest[0].id if latest else 0
    bank = options.get('quiz_bank', {})
    protected = bool(getattr(src, 'noforwards', False))
    if bank:
        unmatched = set(bank)
        job['stage'] = 'Checking quiz positions'
        async for msg in client.iter_messages(src, reverse=True, max_id=last + 1):
            if job['stop']:
                raise CloneStopped()
            if isinstance(msg.media, types.MessageMediaPoll):
                if msg.id in bank:
                    unmatched.discard(msg.id)
        if unmatched:
            raise PollUnavailable(f"Quiz file message ID {min(unmatched)} does not match a poll in this source.")
        job['stage'] = 'Cloning group'
    result = await call(lambda: client(functions.channels.CreateChannelRequest(
        src.title, info.about or '', megagroup=True, forum=forum)))
    dst = next(c for c in result.chats if getattr(c, 'megagroup', False))
    job['dst'] = f'-100{dst.id}'
    invite = await call(lambda: client(functions.messages.ExportChatInviteRequest(dst)))
    job['dst'] = invite.link
    await notice(f'New group: {invite.link}', parse_mode=None)
    links = GroupLinks(src, dst, invite.link, getattr(info.exported_invite, 'link', None))

    if getattr(src, 'photo', None):
        try:
            photo = await call(lambda: client.download_profile_photo(src, file=bytes))
            if photo:
                upload = await call(lambda: client.upload_file(photo, file_name='group.jpg'))
                await call(lambda: client(functions.channels.EditPhotoRequest(
                    dst, types.InputChatUploadedPhoto(file=upload))))
        except CloneStopped:
            raise
        except Exception as exc:
            error('group photo', exc)

    topic_ids = {1: 1} if forum else {}
    for t in topics:
        if t.id == 1:
            if t.title != 'General':
                await call(lambda: client(functions.messages.EditForumTopicRequest(dst, 1, title=t.title)))
            continue
        request = functions.messages.CreateForumTopicRequest(
            dst, t.title, icon_color=t.icon_color, icon_emoji_id=t.icon_emoji_id)
        try:
            result = await call(lambda: client(request))
        except RPCError as exc:
            if not t.icon_emoji_id:
                raise
            error(f'custom icon for topic {t.id}', exc)
            request.icon_emoji_id = None
            result = await call(lambda: client(request))
        topic_ids[t.id] = next(u.message.id for u in result.updates
                               if isinstance(getattr(getattr(u, 'message', None), 'action', None),
                                             types.MessageActionTopicCreate))
    links.ids.update(topic_ids)
    pending = []
    async for batch in batches(client, src, last):
        if job['stop']:
            raise CloneStopped()
        first = batch[0]
        job['cur_id'] = first.id
        # A user-supplied quiz can occupy its original position in the new topic.
        # Skip protected third-party items before preparing files or captions.
        blocked = [m for m in batch if (protected or getattr(m, 'noforwards', False))
                   and not (getattr(src, 'creator', False) or getattr(m, 'out', False) or m.id in bank)]
        if blocked:
            job['skipped'] += len(batch)
            job['unavailable_polls'] = job.get('unavailable_polls', 0) + sum(
                isinstance(m.media, types.MessageMediaPoll) for m in blocked)
            error(f"source IDs {', '.join(str(m.id) for m in batch)}",
                  ValueError("Source restricts copying this item or album."))
            continue
        header = first.reply_to
        root = None
        if forum and getattr(header, 'forum_topic', False):
            root = header.reply_to_top_id or header.reply_to_msg_id
        parent = getattr(header, 'reply_to_msg_id', None)
        target = topic_ids.get(root)
        reply = (links.ids.get(parent) if not getattr(header, 'reply_to_peer_id', None) else None) or target
        originals = [caption(msg) for msg in batch]
        rewritten = [links.rewrite(*c) for c in originals]
        try:
            if root and root not in topic_ids:
                raise ValueError(f'Source topic {root} is unavailable')
            opts = dict(options, group_links=links, topic_id=target, reply_to=reply,
                        captions={m.id: r[:2] for m, r in zip(batch, rewritten)})
            sent = await transfer(dst, batch, opts)
            if job['stop']:
                raise CloneStopped()
            if not sent:
                continue
            for m, new, original, initial in zip(batch, sent, originals, rewritten):
                links.ids[m.id] = new.id
                if initial[2] and not isinstance(m.media, types.MessageMediaPoll):
                    job['unresolved'] += 1
                    pending.append((new.id, original, initial[:2]))
        except (CloneStopped, PollUnavailable):
            raise
        except Exception as exc:
            job['failed'] += len(batch)
            error(f'message {first.id}', exc)
        await asyncio.sleep(job['delay'])

    job['stage'] = 'Updating links'
    for msg_id, original, before in pending:
        text, entities, unresolved = links.rewrite(*original)
        if (text, entities) != before:
            try:
                await call(lambda: client.edit_message(dst, msg_id, text, formatting_entities=entities,
                                                       parse_mode=None, link_preview=False))
            except MessageNotModifiedError:
                pass
            except CloneStopped:
                raise
            except Exception as exc:
                error(f'links in destination message {msg_id}', exc)
                continue
        if not unresolved:
            job['unresolved'] -= 1
    pinned = [topic_ids[t.id] for t in reversed(topics) if getattr(t, 'pinned', False)]
    if pinned:
        await call(lambda: client(functions.messages.ReorderPinnedForumTopicsRequest(dst, pinned, force=True)))
    for t in topics:
        if t.closed or t.hidden:
            await call(lambda: client(functions.messages.EditForumTopicRequest(
                dst, topic_ids[t.id], closed=t.closed or None, hidden=t.hidden or None)))


class CloneStopped(Exception):
    pass
