"""Clone a Telegram group's visible history using its member's MTProto client."""
import asyncio
import copy
import re
from urllib.parse import parse_qsl, urlencode, urlsplit

from telethon import functions, types
from telethon.errors import FloodWaitError, MessageNotModifiedError, RPCError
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
            opts = dict(options, destination_topic_id=target, reply_to=reply,
                        captions={m.id: r[:2] for m, r in zip(batch, rewritten)})
            sent = await transfer(dst, batch, opts)
            if job['stop']:
                raise CloneStopped()
            if not sent:
                continue
            for m, new, original, initial in zip(batch, sent, originals, rewritten):
                links.ids[m.id] = new.id
                if (initial[2] or original != initial[:2]) and not isinstance(m.media, types.MessageMediaPoll):
                    before = (new.message or '', new.entities or [])
                    if initial[2] or before != initial[:2]:
                        job['unresolved'] += 1
                        pending.append((new.id, original, before))
        except CloneStopped:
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
