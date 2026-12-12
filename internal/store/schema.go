package store

// ddl installs (idempotently) everything pgfs needs inside one schema.
// {{S}} is replaced by the quoted schema name.
//
// Design:
//   - node          one row per file / directory / symlink (adjacency list).
//   - node_version  copy-on-write snapshots of a node *before* each change,
//     written by an AFTER trigger, so direct SQL edits are versioned too.
//   - oplog         one entry per logical operation, pointing at the snapshot.
//   - savepoint     named bookmarks into the oplog (manual or automatic).
//   - undo_to()     reverts every oplog entry after a given id, in reverse order.
//
// Only plain PostgreSQL features are used (no extensions).
const ddl = `
create schema if not exists {{S}};

create table if not exists {{S}}.node (
    id        bigserial primary key,
    parent_id bigint,
    name      text        not null,
    kind      char(1)     not null check (kind in ('d', 'f', 'l')),
    mode      integer     not null,
    uid       integer     not null default 0,
    gid       integer     not null default 0,
    content   bytea,
    target    text,
    size      bigint generated always as (coalesce(octet_length(content), octet_length(target), 0)) stored,
    mtime     timestamptz not null default clock_timestamp(),
    ctime     timestamptz not null default clock_timestamp(),
    constraint node_parent_fk foreign key (parent_id) references {{S}}.node (id) deferrable initially immediate,
    constraint node_name_uq unique (parent_id, name) deferrable initially immediate,
    constraint node_name_ok check (
        (parent_id is null and name = '')
        or (parent_id is not null and name <> '' and position('/' in name) = 0 and name not in ('.', '..'))
    )
);
create unique index if not exists node_single_root on {{S}}.node ((true)) where parent_id is null;

insert into {{S}}.node (id, parent_id, name, kind, mode)
select 1, null, '', 'd', 493 where not exists (select 1 from {{S}}.node where parent_id is null);
select setval(pg_get_serial_sequence('{{S}}.node', 'id'), greatest((select max(id) from {{S}}.node), 1));

create table if not exists {{S}}.node_version (
    vid       bigserial primary key,
    node_id   bigint      not null,
    parent_id bigint,
    name      text        not null,
    path      text        not null,
    kind      char(1)     not null,
    mode      integer     not null,
    uid       integer     not null,
    gid       integer     not null,
    content   bytea,
    target    text,
    mtime     timestamptz not null,
    ctime     timestamptz not null,
    saved_at  timestamptz not null default clock_timestamp()
);
create index if not exists node_version_node_idx on {{S}}.node_version (node_id, vid);
create index if not exists node_version_path_idx on {{S}}.node_version (path text_pattern_ops);

create table if not exists {{S}}.oplog (
    id         bigserial primary key,
    at         timestamptz not null default clock_timestamp(),
    txid       bigint      not null default txid_current(),
    db_user    text        not null default current_user,
    app_user   text,
    op         text        not null,
    node_id    bigint      not null,
    path       text        not null,
    old_path   text,
    vid_before bigint references {{S}}.node_version (vid) on delete set null,
    undo_of    bigint
);
create index if not exists oplog_node_idx on {{S}}.oplog (node_id, id);

create table if not exists {{S}}.savepoint (
    name       text primary key,
    log_id     bigint      not null,
    at         timestamptz not null default clock_timestamp(),
    created_by text        not null default current_user,
    auto       boolean     not null default false
);

create or replace function {{S}}.join_path(parent_path text, child text) returns text
language sql immutable as $f$
    select case when parent_path = '/' then '/' || child else parent_path || '/' || child end
$f$;

create or replace function {{S}}.node_path(p_id bigint) returns text
language sql stable as $f$
    with recursive up (id, parent_id, name, d) as (
        select id, parent_id, name, 0 from {{S}}.node where id = p_id
        union all
        select n.id, n.parent_id, n.name, up.d + 1
        from {{S}}.node n join up on n.id = up.parent_id
    )
    select case when count(*) = 0 then null
                else '/' || coalesce(string_agg(name, '/' order by d desc) filter (where parent_id is not null), '')
           end
    from up
$f$;

create or replace function {{S}}.track() returns trigger
language plpgsql as $f$
declare
    v_vid  bigint;
    v_op   text;
    v_old  text;
    v_new  text;
    v_user text   := nullif(current_setting('pgfs.user', true), '');
    v_undo bigint := nullif(current_setting('pgfs.undo_of', true), '')::bigint;
begin
    if tg_op = 'INSERT' then
        insert into {{S}}.oplog (app_user, op, node_id, path, undo_of)
        values (v_user,
                case new.kind when 'd' then 'mkdir' when 'l' then 'symlink' else 'create' end,
                new.id, {{S}}.node_path(new.id), v_undo);
        return null;
    end if;

    if old.parent_id is null then
        return null; -- the root itself is never versioned
    end if;
    v_old := {{S}}.join_path(coalesce({{S}}.node_path(old.parent_id), '/?'), old.name);

    if tg_op = 'UPDATE' then
        if new.content is not distinct from old.content
           and new.target is not distinct from old.target
           and new.parent_id is not distinct from old.parent_id
           and new.name = old.name and new.kind = old.kind
           and new.mode = old.mode and new.uid = old.uid and new.gid = old.gid then
            return null; -- timestamp-only change: not worth a version
        end if;
        v_op := case
            when new.content is distinct from old.content
              or new.target is distinct from old.target
              or new.kind <> old.kind then 'write'
            when new.parent_id is distinct from old.parent_id or new.name <> old.name then 'rename'
            when new.mode <> old.mode then 'chmod'
            else 'chown' end;
        v_new := {{S}}.node_path(new.id);
    else
        v_op  := 'delete';
        v_new := v_old;
    end if;

    insert into {{S}}.node_version (node_id, parent_id, name, path, kind, mode, uid, gid, content, target, mtime, ctime)
    values (old.id, old.parent_id, old.name, v_old, old.kind, old.mode, old.uid, old.gid,
            old.content, old.target, old.mtime, old.ctime)
    returning vid into v_vid;

    insert into {{S}}.oplog (app_user, op, node_id, path, old_path, vid_before, undo_of)
    values (v_user, v_op, old.id, v_new, case when v_new <> v_old then v_old end, v_vid, v_undo);
    return null;
end
$f$;

drop trigger if exists node_track on {{S}}.node;
create trigger node_track after insert or update or delete on {{S}}.node
    for each row execute function {{S}}.track();

-- Create an automatic savepoint when the filesystem has been idle for longer than gap.
create or replace function {{S}}.autosave(gap interval) returns void
language plpgsql as $f$
declare
    last_at timestamptz;
    last_id bigint;
begin
    select at, id into last_at, last_id from {{S}}.oplog order by id desc limit 1;
    if last_id is null or last_at > clock_timestamp() - gap then
        return;
    end if;
    if exists (select 1 from {{S}}.savepoint where log_id = last_id) then
        return;
    end if;
    insert into {{S}}.savepoint (name, log_id, auto)
    values ('auto-' || to_char(last_at at time zone 'UTC', 'YYYYMMDD"T"HH24MISS"Z"'), last_id, true)
    on conflict do nothing;
end
$f$;

-- Revert every operation logged after p_target, newest first.
-- The reversal itself goes through the trigger, so an undo is logged and can be undone.
create or replace function {{S}}.undo_to(p_target bigint) returns integer
language plpgsql as $f$
declare
    r  record;
    hi bigint;
    n  integer := 0;
begin
    set constraints all deferred;
    select coalesce(max(id), 0) into hi from {{S}}.oplog;
    for r in select * from {{S}}.oplog where id > p_target and id <= hi order by id desc loop
        perform set_config('pgfs.undo_of', r.id::text, true);
        if r.op in ('create', 'mkdir', 'symlink') then
            delete from {{S}}.node where id = r.node_id;
        elsif r.vid_before is null then
            raise exception 'pgfs: cannot undo oplog entry %: its snapshot was pruned', r.id;
        elsif r.op = 'delete' then
            insert into {{S}}.node (id, parent_id, name, kind, mode, uid, gid, content, target, mtime, ctime)
            select node_id, parent_id, name, kind, mode, uid, gid, content, target, mtime, ctime
            from {{S}}.node_version where vid = r.vid_before;
        else
            update {{S}}.node n
               set parent_id = v.parent_id, name = v.name, kind = v.kind, mode = v.mode,
                   uid = v.uid, gid = v.gid, content = v.content, target = v.target, mtime = v.mtime
              from {{S}}.node_version v
             where v.vid = r.vid_before and n.id = r.node_id;
        end if;
        n := n + 1;
    end loop;
    perform set_config('pgfs.undo_of', '', true);
    set constraints all immediate;
    return n;
end
$f$;
`
