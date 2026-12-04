local fio = require('fio')
local t = require('luatest')
local replica_set = require('luatest.replica_set')
local server = require('luatest.server')

local EXIT_MSG = 'exiting to drop the rest on the next start'

local function prepare(cg)
    cg.replica_set = replica_set:new({})
    cg.box_cfg = {
        replication = {
            server.build_listen_uri('old', cg.replica_set.id),
            server.build_listen_uri('new', cg.replica_set.id),
        },
        replication_timeout = 0.1,
        replication_connect_timeout = 5,
        replication_synchro_quorum = 1,
        replication_synchro_timeout = 1000,
        election_timeout = 1000,
        election_fencing_mode = 'off',
        election_mode = 'voter',
    }
    for _, name in ipairs({'old', 'new'}) do
        cg[name] = cg.replica_set:build_and_add_server({
            alias = name,
            box_cfg = table.copy(cg.box_cfg),
        })
    end
    cg.old.box_cfg.election_mode = 'manual'
    cg.replica_set:start()
end

-- Make both instances commit transactions unknown to each other.
local function diverge(cg, engine)
    cg.old:exec(function(engine)
        box.ctl.promote()
        box.ctl.wait_rw()
        local s = box.schema.space.create('test', {
            is_sync = true,
            engine = engine,
        })
        s:create_index('pk')
        s:replace{1}
    end, {engine})
    cg.new:wait_for_vclock_of(cg.old)
    cg.old:exec(function() box.cfg{replication = {}} end)
    cg.new:exec(function() box.cfg{replication = {}} end)
    cg.old:exec(function() box.space.test:replace{2} end)
    cg.new:exec(function()
        box.cfg{election_mode = 'manual'}
        box.ctl.promote()
        box.ctl.wait_rw()
        box.space.test:replace{3}
    end)
end

local function reconnect(cg)
    for _, name in ipairs({'new', 'old'}) do
        cg[name]:exec(function(uris)
            -- Don't wait for the diverged peer, otherwise the instance becomes
            -- an orphan.
            box.cfg{replication_connect_timeout = 1e-9}
            box.cfg{replication = uris}
            t.assert_equals(box.info.status, 'running')
        end, {cg.box_cfg.replication})
    end
end

local function wait_split_brain(instance, upstream)
    instance:exec(function(id)
        t.helpers.retrying({timeout = 120}, function()
            local upstream = box.info.replication[id].upstream
            t.assert_equals(upstream.status, 'stopped')
            t.assert_str_contains(upstream.message, 'Split-Brain discovered')
        end)
    end, {upstream:get_instance_id()})
end

local function resolve(instance, leader_uuid)
    -- The connection may be closed before the response is sent.
    pcall(instance.exec, instance, function(uuid)
        box.ctl.resolve_split_brain(uuid)
    end, {leader_uuid})
    t.helpers.retrying({timeout = 120}, function()
        t.assert_not(instance.process:is_alive())
    end)
    t.assert(instance:grep_log(EXIT_MSG))
end

local function backup(instance, ext)
    return fio.glob(fio.pathjoin(instance.workdir, '.split-brain-backup-*',
                                 '*' .. ext))
end

local function wait_repaired(instance)
    t.helpers.retrying({timeout = 120}, function()
        t.assert(instance:grep_log('the split%-brain is resolved'))
    end)
end

-- Check that the data is the same and the replication works both ways.
local function check_repaired(cg)
    cg.old:wait_for_vclock_of(cg.new)
    t.assert_equals(cg.old:exec(function()
        return box.space.test:select()
    end), {{1}, {3}})
    cg.old:assert_follows_upstream(cg.new:get_instance_id())
    t.helpers.retrying({timeout = 120}, function()
        cg.new:assert_follows_upstream(cg.old:get_instance_id())
    end)
    wait_repaired(cg.old)
    cg.new:exec(function() box.cfg{election_mode = 'voter'} end)
    cg.old:exec(function()
        box.cfg{election_mode = 'manual'}
        box.ctl.promote()
        box.ctl.wait_rw()
        box.space.test:replace{4}
    end)
    cg.new:wait_for_vclock_of(cg.old)
    t.assert_equals(cg.new:exec(function()
        return box.space.test:select()
    end), {{1}, {3}, {4}})
end

local g = t.group('resolve_split_brain')

g.before_each(prepare)

g.after_each(function(cg)
    cg.replica_set:drop()
end)

g.test_errors = function(cg)
    local old_uuid = cg.old:get_instance_uuid()
    cg.new:exec(function(old_uuid)
        local resolve = box.ctl.resolve_split_brain
        t.assert_error_msg_equals('Invalid UUID: abc', resolve, 'abc')
        t.assert_error_msg_equals('there is no split-brain with ' .. old_uuid,
                                  resolve, old_uuid)
        local uuid = require('uuid').str()
        t.assert_error_msg_equals('there is no split-brain with ' .. uuid,
                                  resolve, uuid)
    end, {old_uuid})
    local anon = cg.replica_set:build_and_add_server({
        alias = 'anon',
        box_cfg = {
            replication = cg.box_cfg.replication,
            replication_anon = true,
            read_only = true,
        },
    })
    anon:start()
    anon:exec(function(old_uuid)
        t.assert_error_msg_equals(
            'Anonymous replica does not support ' ..
            'box.ctl.resolve_split_brain()',
            box.ctl.resolve_split_brain, old_uuid)
    end, {old_uuid})
    anon:drop()
    diverge(cg, 'memtx')
    reconnect(cg)
    wait_split_brain(cg.new, cg.old)
    cg.new:exec(function(old_uuid)
        t.assert_error_msg_equals(
            'Writable instance does not support ' ..
            'box.ctl.resolve_split_brain()',
            box.ctl.resolve_split_brain, old_uuid)
    end, {old_uuid})
end

-- The only leader goes down while the old one is being rebootstrapped. The old
-- leader is empty and must not create a new replicaset.
g.test_leader_is_down = function(cg)
    diverge(cg, 'vinyl')
    cg.old:exec(function() box.cfg{election_mode = 'voter'} end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    local old_uuid = cg.old:get_instance_uuid()
    cg.old_id = cg.old:get_instance_id()
    local replicaset_uuid = cg.new:exec(function()
        return box.info.replicaset.uuid
    end)
    resolve(cg.old, cg.new:get_instance_uuid())
    cg.new:stop()

    cg.old.box_cfg.election_mode = 'voter'
    cg.old.box_cfg.replication_connect_timeout = 0.1
    cg.old.box_cfg.bootstrap_strategy = 'supervised'
    cg.old.env = cg.old.env or {}
    cg.old.env.TARANTOOL_RUN_BEFORE_BOX_CFG =
        'box.ctl.make_bootstrap_leader({graceful = true})'
    cg.old:start({wait_until_ready = false})
    t.helpers.retrying({timeout = 120}, function()
        t.assert(cg.old:grep_log('waiting for a writable leader'))
    end)
    cg.old.box_cfg.bootstrap_strategy = 'auto'
    cg.old.env.TARANTOOL_RUN_BEFORE_BOX_CFG = nil
    cg.old:restart(nil, {wait_until_ready = false})

    -- The leader has restarted and is read-only now. The old one doesn't join
    -- it yet, and the leader has no reason to drop its data.
    cg.new.box_cfg.replication_connect_timeout = 0.1
    cg.new:start()
    cg.new:exec(function(uuid)
        t.assert_error_msg_equals('there is no split-brain with ' .. uuid,
                                  box.ctl.resolve_split_brain, uuid)
    end, {old_uuid})
    cg.new:exec(function(id)
        t.helpers.retrying({timeout = 120}, function()
            t.assert_not_equals(box.info.replication[id].upstream, nil)
            t.assert_not_equals(box.info.replication[id].upstream.status,
                                'follow')
        end)
    end, {cg.old_id})
    t.assert(cg.old.process:is_alive())
    t.assert_equals(fio.glob(fio.pathjoin(cg.old.workdir, '*.snap')), {})

    cg.new:exec(function()
        box.cfg{election_mode = 'manual'}
        box.ctl.promote()
    end)
    cg.old:wait_until_ready()
    t.assert_equals(cg.old:exec(function()
        return box.info.replicaset.uuid
    end), replicaset_uuid)
    check_repaired(cg)
end

-- The peer's PROMOTE isn't the reason of the split-brain, so the peer may be
-- the stale side. The instance must not drop its data, even if it is
-- read-only.
g.test_stale_peer = function(cg)
    diverge(cg, 'memtx')
    for _, name in ipairs({'old', 'new'}) do
        cg[name]:exec(function() box.cfg{election_mode = 'voter'} end)
    end
    reconnect(cg)
    wait_split_brain(cg.new, cg.old)
    cg.new:exec(function(uuid)
        t.assert_error_msg_equals(
            'the split-brain with ' .. uuid .. ' isn\'t caused by its ' ..
            'PROMOTE or DEMOTE', box.ctl.resolve_split_brain, uuid)
        t.assert_equals(box.space.test:select(), {{1}, {3}})
    end, {cg.old:get_instance_uuid()})
end

-- Nobody is reachable when the instance starts to rebootstrap. It waits even if
-- it isn't connected to itself, like with other bootstrap strategies.
g.test_rebootstrap_without_peers = function(cg)
    diverge(cg, 'vinyl')
    cg.old:exec(function() box.cfg{election_mode = 'voter'} end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    resolve(cg.old, cg.new:get_instance_uuid())
    cg.new:stop()
    cg.old.box_cfg.election_mode = 'voter'
    cg.old.box_cfg.replication = {cg.box_cfg.replication[2]}
    cg.old.box_cfg.bootstrap_strategy = 'legacy'
    cg.old:start({wait_until_ready = false})
    t.helpers.retrying({timeout = 120}, function()
        t.assert(cg.old:grep_log('waiting for a writable leader'))
    end)
    t.assert(cg.old.process:is_alive())
    cg.new:start()
    cg.new:exec(function()
        box.cfg{election_mode = 'manual'}
        box.ctl.promote()
    end)
    cg.old:wait_until_ready()
    check_repaired(cg)
end

-- The leader is lost for good, and nobody else has its history. The instance
-- keeps what it has, but doesn't reuse the LSNs of the dropped transactions.
g.test_finish_without_leader = function(cg)
    diverge(cg, 'memtx')
    cg.old:exec(function() box.cfg{election_mode = 'voter'} end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    local id = cg.old:get_instance_id()
    local lsn = cg.old:exec(function(id)
        return box.info.vclock[id]
    end, {id})
    resolve(cg.old, cg.new:get_instance_uuid())
    cg.new:stop()
    cg.old.box_cfg.election_mode = 'manual'
    cg.old.box_cfg.replication = {cg.box_cfg.replication[1]}
    cg.old:start()
    cg.old:exec(function(id, lsn, uuid)
        t.assert(box.info.vclock[id] < lsn)
        t.assert_error_msg_equals(
            'Split-brain repair does not support manual elections',
            box.ctl.promote)
        box.ctl.resolve_split_brain(uuid)
        t.assert_equals(box.info.vclock[id], lsn)
        box.ctl.promote()
        box.ctl.wait_rw()
        box.space.test:replace{4}
        t.assert_equals(box.space.test:select(), {{1}, {4}})
    end, {id, lsn, cg.old:get_instance_uuid()})
    wait_repaired(cg.old)
end

local pg = t.group('resolve_split_brain_data', {
    {case = 'cut'},
    {case = 'no_snapshot'},
    {case = 'vinyl'},
})

pg.before_each(prepare)

pg.after_each(function(cg)
    cg.replica_set:drop()
end)

pg.test_resolve = function(cg)
    local case = cg.params.case
    diverge(cg, case == 'vinyl' and 'vinyl' or 'memtx')
    cg.old:exec(function(case)
        if case == 'no_snapshot' then
            box.cfg{checkpoint_count = 1}
        end
        if case ~= 'cut' then
            box.snapshot()
        end
        box.cfg{election_mode = 'voter'}
    end, {case})
    if case == 'no_snapshot' then
        t.helpers.retrying({timeout = 120}, function()
            local pattern = fio.pathjoin(cg.old.workdir, '*.snap')
            t.assert_equals(#fio.glob(pattern), 1)
        end)
    end
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    local uuid = cg.old:get_instance_uuid()
    resolve(cg.old, cg.new:get_instance_uuid())

    cg.old.box_cfg.election_mode = 'voter'
    cg.old:start()
    t.assert_equals(cg.old:get_instance_uuid(), uuid)
    if case == 'cut' then
        t.assert(cg.old:grep_log('cut the journal at vclock'))
    else
        t.assert(cg.old:grep_log(case == 'vinyl' and
                                 'the instance has vinyl data' or
                                 'all snapshots are too new'))
        t.assert(cg.old:grep_log('bootstrapping replica from'))
    end
    t.assert_equals(#backup(cg.old, '.snap') > 0, case ~= 'cut')
    t.assert_not_equals(backup(cg.old, '.xlog'), {})
    t.assert_equals(#backup(cg.old, '.vylog') > 0, case == 'vinyl')
    check_repaired(cg)

    cg.old:restart()
    t.assert_equals(cg.old:exec(function()
        return box.space.test:select()
    end), {{1}, {3}, {4}})
end

local function read_marker(instance)
    local f = fio.open(fio.pathjoin(instance.workdir, 'split_brain.marker'))
    local data = f:read()
    f:close()
    return data
end

local function write_marker(instance, data)
    local f = fio.open(fio.pathjoin(instance.workdir, 'split_brain.marker'),
                       {'O_CREAT', 'O_WRONLY', 'O_TRUNC'}, tonumber('644', 8))
    f:write(data)
    f:close()
end

-- Make the old instance diverge and stop it right after the repair is
-- scheduled.
local function schedule(cg, engine)
    diverge(cg, engine or 'memtx')
    cg.old:exec(function() box.cfg{election_mode = 'voter'} end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    resolve(cg.old, cg.new:get_instance_uuid())
    cg.old.box_cfg.election_mode = 'voter'
end

-- Only the diverged transactions are dropped even if the connection is old and
-- there are newer snapshots. The vote and older local changes are kept.
g.test_cut_point_and_local_data = function(cg)
    cg.old:exec(function()
        box.ctl.promote()
        box.ctl.wait_rw()
        box.schema.space.create('loc', {is_local = true}):create_index('pk')
        box.schema.space.create('common', {is_sync = true}):create_index('pk')
        for i = 1, 20 do
            box.space.common:replace{i}
            box.space.loc:replace{i}
        end
        box.snapshot()
        box.space.common:replace{21}
        box.snapshot()
    end)
    diverge(cg, 'memtx')
    local vote = cg.old:exec(function()
        box.space.loc:replace{21}
        box.snapshot()
        box.space.loc:replace{22}
        box.cfg{election_mode = 'voter'}
        return {box.info.election.term, box.info.election.vote}
    end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    resolve(cg.old, cg.new:get_instance_uuid())
    cg.old.box_cfg.election_mode = 'voter'
    cg.old:start()
    t.assert(cg.old:grep_log('cut the journal at vclock'))
    t.assert_not(cg.old:grep_log('bootstrapping replica from'))
    cg.old:exec(function(vote)
        t.assert_equals(box.space.loc:count(), 20)
        t.assert_equals(box.space.common:count(), 21)
        t.assert_ge(box.info.election.term, vote[1])
        if box.info.election.term == vote[1] then
            t.assert_equals(box.info.election.vote, vote[2])
        end
    end, {vote})
    check_repaired(cg)
end

-- The instance has written something after the repair was scheduled, for
-- example, because an older version ignored the marker. These LSNs can't be
-- reused too.
g.test_rows_after_marker = function(cg)
    schedule(cg)
    local marker = read_marker(cg.old)
    fio.unlink(fio.pathjoin(cg.old.workdir, 'split_brain.marker'))
    cg.old.box_cfg.replication = {}
    cg.old.box_cfg.election_mode = 'manual'
    cg.old:start()
    local lsn = cg.old:exec(function()
        box.ctl.promote()
        box.ctl.wait_rw()
        for i = 5, 10 do
            box.space.test:replace{i}
        end
        return box.info.lsn
    end)
    cg.old:stop()
    write_marker(cg.old, marker)
    cg.old.box_cfg.replication = cg.box_cfg.replication
    cg.old.box_cfg.election_mode = 'voter'
    cg.old:start()
    wait_repaired(cg.old)
    t.assert_equals(cg.old:exec(function() return box.info.lsn end), lsn)
    check_repaired(cg)
end

-- The journal after the snapshot to start from was removed because of a full
-- disk, while the snapshot wasn't.
g.test_missing_xlogs = function(cg)
    diverge(cg, 'memtx')
    local xlogs = fio.glob(fio.pathjoin(cg.old.workdir, '*.xlog'))
    cg.old:exec(function()
        box.snapshot()
        box.space.test:replace{5}
        box.cfg{election_mode = 'voter'}
    end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    resolve(cg.old, cg.new:get_instance_uuid())
    for _, path in ipairs(xlogs) do
        fio.unlink(path)
    end
    cg.old.box_cfg.election_mode = 'voter'
    cg.old:start()
    t.assert(cg.old:grep_log('some xlogs before the cut are removed'))
    t.assert(cg.old:grep_log('bootstrapping replica from'))
    check_repaired(cg)
end

-- The journal can't be read, so there is nothing to cut.
g.test_broken_xlog = function(cg)
    schedule(cg)
    local xlogs = fio.glob(fio.pathjoin(cg.old.workdir, '*.xlog'))
    table.sort(xlogs)
    local f = fio.open(xlogs[1], {'O_WRONLY'})
    f:pwrite(('x'):rep(100), f:stat().size / 2)
    f:close()
    cg.old:start()
    t.assert(cg.old:grep_log("can't cut the journal"))
    t.assert(cg.old:grep_log('bootstrapping replica from'))
    check_repaired(cg)
end

-- The instance has crashed while it was replacing the files.
g.test_interrupted_replace = function(cg)
    schedule(cg)
    local marker = read_marker(cg.old)
    cg.old:start()
    check_repaired(cg)
    cg.old:stop()
    -- Return to the state when only the last rename hasn't been done.
    local orig = backup(cg.old, '.xlog')
    table.sort(orig)
    local xlog = fio.pathjoin(cg.old.workdir, fio.basename(orig[1]))
    for _, path in ipairs(fio.glob(fio.pathjoin(cg.old.workdir, '*.xlog'))) do
        if path > xlog then
            fio.unlink(path)
        end
    end
    fio.rename(xlog, orig[1] .. '.cut')
    fio.copyfile(orig[1], xlog)
    local signature = tonumber(fio.basename(orig[1], '.xlog'))
    marker = marker:gsub('^cut', 'replace')
    marker = marker:gsub('%-1\n', ('%d\n'):format(signature))
    write_marker(cg.old, marker)
    cg.old:start()
    t.assert_equals(fio.glob(orig[1] .. '.cut'), {})
    cg.old:wait_for_vclock_of(cg.new)
    t.assert_equals(cg.old:exec(function()
        return box.space.test:select()
    end), {{1}, {3}, {4}})
end

g.test_separate_dirs = function(cg)
    for _, dir in ipairs({'memtx', 'wal', 'vinyl'}) do
        fio.mktree(fio.pathjoin(cg.old.workdir, dir))
    end
    cg.old:stop()
    for ext, dir in pairs({snap = 'memtx', xlog = 'wal', vylog = 'vinyl'}) do
        local pattern = fio.pathjoin(cg.old.workdir, '*.' .. ext)
        for _, path in ipairs(fio.glob(pattern)) do
            fio.rename(path, fio.pathjoin(cg.old.workdir, dir,
                                          fio.basename(path)))
        end
        cg.old.box_cfg[dir .. '_dir'] = dir
    end
    cg.old.box_cfg.memtx_use_sort_data = true
    cg.old:start()
    diverge(cg, 'memtx')
    cg.old:exec(function()
        box.snapshot()
        box.cfg{election_mode = 'voter'}
    end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    local marker = fio.pathjoin(cg.old.workdir, 'wal', 'split_brain.marker')
    resolve(cg.old, cg.new:get_instance_uuid())
    t.assert(fio.path.exists(marker))
    cg.old.box_cfg.election_mode = 'voter'
    cg.old:start()
    check_repaired(cg)
    t.assert_not(fio.path.exists(marker))
    for ext, dir in pairs({snap = 'memtx', sortdata = 'memtx', xlog = 'wal'}) do
        t.assert_not_equals(fio.glob(fio.pathjoin(
            cg.old.workdir, dir, '.split-brain-backup-*', '*.' .. ext)), {})
    end
end

-- The third instance has seen the dropped transactions and comes back after the
-- repair. It must get all the new ones.
local tg = t.group('resolve_split_brain_third', t.helpers.matrix({
    engine = {'memtx', 'vinyl'},
}))

tg.before_each(function(cg)
    prepare(cg)
    cg.third = cg.replica_set:build_and_add_server({
        alias = 'third',
        box_cfg = table.copy(cg.box_cfg),
    })
    cg.third:start()
    cg.third:wait_for_vclock_of(cg.old)
end)

tg.after_each(function(cg)
    cg.replica_set:drop()
end)

tg.test_no_lsn_reuse = function(cg)
    local third_uri = server.build_listen_uri('third', cg.replica_set.id)
    local uris = table.copy(cg.box_cfg.replication)
    table.insert(uris, third_uri)
    cg.old:exec(function(engine)
        box.ctl.promote()
        box.ctl.wait_rw()
        box.schema.space.create('test', {is_sync = true, engine = engine})
        box.space.test:create_index('pk')
        box.space.test:replace{1}
    end, {cg.params.engine})
    cg.new:wait_for_vclock_of(cg.old)
    cg.third:wait_for_vclock_of(cg.old)
    cg.new:exec(function() box.cfg{replication = {}} end)
    cg.old:exec(function()
        box.cfg{replication_synchro_quorum = 3}
        rawset(_G, 'f', require('fiber').new(function()
            box.space.test:replace{2}
        end))
    end)
    cg.third:exec(function(id)
        t.helpers.retrying({timeout = 120}, function()
            t.assert_gt(box.info.synchro.queue.len, 0)
        end)
        t.assert_equals(box.info.synchro.queue.owner, id)
    end, {cg.old:get_instance_id()})
    cg.third:stop()
    cg.old:exec(function()
        box.cfg{replication_synchro_quorum = 1}
        t.helpers.retrying({timeout = 120}, function()
            t.assert_equals(box.info.synchro.queue.len, 0)
        end)
        box.cfg{replication = {}, election_mode = 'voter'}
    end)
    cg.new:exec(function()
        box.cfg{election_mode = 'manual'}
        box.ctl.promote()
        box.ctl.wait_rw()
        box.space.test:replace{3}
    end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    resolve(cg.old, cg.new:get_instance_uuid())
    cg.old.box_cfg.election_mode = 'voter'
    cg.old.box_cfg.replication_connect_timeout = 1
    -- A rebootstrap requires all the registered instances to be listed.
    cg.old.box_cfg.replication = uris
    cg.old:start()
    check_repaired(cg)

    cg.third.box_cfg.replication = uris
    cg.third:start()
    cg.third:wait_for_vclock_of(cg.old)
    t.assert_equals(cg.third:exec(function()
        return box.space.test:select()
    end), {{1}, {3}, {4}})
end

-- The old leader and the third instance have {2}, the new leader doesn't.
local function diverge_with_third(cg)
    cg.uris = table.copy(cg.box_cfg.replication)
    table.insert(cg.uris, server.build_listen_uri('third', cg.replica_set.id))
    cg.old:exec(function(engine)
        box.ctl.promote()
        box.ctl.wait_rw()
        box.schema.space.create('test', {is_sync = true, engine = engine})
        box.space.test:create_index('pk')
        box.space.test:replace{1}
    end, {cg.params.engine})
    cg.new:wait_for_vclock_of(cg.old)
    cg.new:exec(function() box.cfg{replication = {}} end)
    cg.old:exec(function() box.space.test:replace{2} end)
    cg.third:wait_for_vclock_of(cg.old)
    for _, name in ipairs({'old', 'third'}) do
        cg[name]:exec(function()
            box.cfg{replication = {}, election_mode = 'voter'}
        end)
    end
    cg.new:exec(function()
        box.cfg{election_mode = 'manual'}
        box.ctl.promote()
        box.ctl.wait_rw()
        box.space.test:replace{3}
    end)
    for _, name in ipairs({'old', 'new', 'third'}) do
        cg[name].box_cfg.replication = cg.uris
        cg[name].box_cfg.replication_connect_timeout = 1
    end
end

-- Schedule a repair in favor of the new leader and stop this leader.
local function schedule_and_stop_leader(cg, name)
    cg[name]:exec(function(uris)
        box.cfg{replication_connect_timeout = 1e-9}
        box.cfg{replication = uris}
    end, {cg.uris})
    wait_split_brain(cg[name], cg.new)
    resolve(cg[name], cg.new:get_instance_uuid())
    cg[name].box_cfg.election_mode = 'voter'
    cg.new:stop()
end

local function data(instance)
    return instance:exec(function() return box.space.test:select() end)
end

local function wait_data(instance, expected)
    t.helpers.retrying({timeout = 120}, function()
        t.assert_equals(data(instance), expected)
    end)
end

-- The dropped transactions were written by another instance, which still has
-- them and is available unlike the leader.
tg.test_no_dropped_rows_from_peer = function(cg)
    t.skip_if(cg.params.engine == 'vinyl', 'nothing to wait for')
    diverge_with_third(cg)
    schedule_and_stop_leader(cg, 'third')
    cg.third:start({wait_until_ready = false})
    t.helpers.retrying({timeout = 120}, function()
        t.assert(cg.third:grep_log("doesn't have the history chosen"))
    end)
    cg.third:wait_until_ready()
    cg.third:exec(function()
        t.assert_equals(box.space.test:select(), {{1}})
        t.assert(box.info.ro)
    end)
    cg.new.box_cfg.election_mode = 'manual'
    cg.new:start()
    wait_data(cg.third, {{1}, {3}})
    wait_repaired(cg.third)
    cg.third:exec(function()
        t.assert_not_equals(box.info.ro_reason, 'waiting_for_own_rows')
    end)
end

-- An instance must not write anything before it gets the leader's history.
tg.test_no_election_during_repair = function(cg)
    t.skip_if(cg.params.engine == 'vinyl', 'box is not configured')
    diverge_with_third(cg)
    schedule_and_stop_leader(cg, 'old')
    cg.third:stop()
    cg.old.box_cfg.election_mode = 'candidate'
    cg.old.box_cfg.election_timeout = 0.1
    cg.old:start({wait_until_ready = false})
    cg.old:wait_until_ready()
    cg.old:exec(function()
        local msg = 'Split-brain repair does not support manual elections'
        t.assert_error_msg_equals(msg, box.ctl.promote)
        t.assert_error_msg_equals(msg, box.ctl.demote)
        require('fiber').sleep(1)
        t.assert_equals(box.info.election.state, 'follower')
        t.assert(box.info.ro)
    end)
    t.assert_not(cg.old:grep_log('RAFT: enter leader state'))

    -- It can be a leader again when the repair is finished.
    cg.new.box_cfg.election_mode = 'voter'
    cg.new:start()
    cg.old:exec(function()
        box.ctl.wait_rw(120)
        box.space.test:replace{4}
        t.assert_equals(box.space.test:select(), {{1}, {3}, {4}})
    end)
    cg.new:wait_for_vclock_of(cg.old)
    t.assert_equals(data(cg.new), {{1}, {3}, {4}})
end

-- The leader will never be back, so the repair is finished with another one.
tg.test_leader_is_lost = function(cg)
    diverge_with_third(cg)
    schedule_and_stop_leader(cg, 'old')
    local uuid = cg.third:get_instance_uuid()
    cg.old.env = cg.old.env or {}
    if cg.params.engine == 'vinyl' then
        -- The instance is waiting for a rebootstrap and isn't available by
        -- iproto.
        cg.old.env.TARANTOOL_RUN_BEFORE_BOX_CFG = ([[
            require('fiber').new(function()
                while true do
                    local ok, err = pcall(box.ctl.resolve_split_brain, '%s')
                    if ok then
                        break
                    end
                    require('log').info('can not resolve: %%s', err)
                    require('fiber').sleep(0.1)
                end
            end)
        ]]):format(uuid)
    end
    cg.old:start({wait_until_ready = false})
    t.helpers.retrying({timeout = 120}, function()
        t.assert(cg.old:grep_log(cg.params.engine == 'vinyl' and
                                 'is not a writable leader' or
                                 "doesn't have the history chosen"))
    end)
    if cg.params.engine == 'memtx' then
        cg.old:wait_until_ready()
        cg.old:exec(function(uuid)
            t.assert_error_msg_equals(uuid .. ' is not a writable leader',
                                      box.ctl.resolve_split_brain, uuid)
        end, {uuid})
    end
    cg.third:exec(function(uris)
        box.cfg{replication_connect_timeout = 1e-9, election_mode = 'manual'}
        box.cfg{replication = uris}
        box.ctl.promote()
        box.ctl.wait_rw()
        box.space.test:replace{5}
    end, {cg.uris})
    if cg.params.engine == 'memtx' then
        cg.old:exec(function(uuid)
            t.helpers.retrying({timeout = 120}, function()
                box.ctl.resolve_split_brain(uuid)
            end)
        end, {uuid})
    end
    cg.old:wait_until_ready()
    wait_data(cg.old, {{1}, {2}, {5}})
    wait_repaired(cg.old)
    cg.old:assert_follows_upstream(cg.third:get_instance_id())
    cg.third:exec(function() box.cfg{election_mode = 'voter'} end)
    cg.old:exec(function()
        box.cfg{election_mode = 'manual'}
        t.helpers.retrying({timeout = 120}, box.ctl.promote)
        box.ctl.wait_rw()
        box.space.test:replace{6}
    end)
    wait_data(cg.third, {{1}, {2}, {5}, {6}})
end

-- The last synchronous transaction is old, and the leader has already removed
-- the journal after it.
g.test_leader_has_no_xlogs = function(cg)
    cg.old:exec(function()
        box.ctl.promote()
        box.ctl.wait_rw()
        local s = box.schema.space.create('test', {is_sync = true})
        s:create_index('pk')
        s:replace{1}
        box.schema.space.create('async'):create_index('pk')
    end)
    cg.new:exec(function() box.cfg{checkpoint_count = 1} end)
    local xlog = fio.glob(fio.pathjoin(cg.new.workdir, '*.xlog'))[1]
    local i = 0
    t.helpers.retrying({timeout = 120, delay = 0.2}, function()
        i = i + 1
        cg.old:exec(function(i) box.space.async:replace{i} end, {i})
        cg.new:wait_for_vclock_of(cg.old)
        cg.new:exec(function() box.snapshot() end)
        t.assert_not(fio.path.exists(xlog))
    end)
    cg.old:exec(function() box.cfg{replication = {}} end)
    cg.new:exec(function() box.cfg{replication = {}} end)
    cg.old:exec(function()
        box.space.test:replace{2}
        box.cfg{election_mode = 'voter'}
    end)
    cg.new:exec(function()
        box.cfg{election_mode = 'manual'}
        box.ctl.promote()
        box.ctl.wait_rw()
        box.space.test:replace{3}
        box.snapshot()
    end)
    reconnect(cg)
    wait_split_brain(cg.old, cg.new)
    resolve(cg.old, cg.new:get_instance_uuid())
    cg.old.box_cfg.election_mode = 'voter'
    cg.old:start({wait_until_ready = false})
    t.helpers.retrying({timeout = 120}, function()
        t.assert_not(cg.old.process:is_alive())
    end)
    t.assert(cg.old:grep_log('exiting to rebootstrap on the next start'))
    cg.old:start()
    check_repaired(cg)
    t.assert_equals(cg.old:exec(function()
        return box.space.async:count()
    end), i)
end
