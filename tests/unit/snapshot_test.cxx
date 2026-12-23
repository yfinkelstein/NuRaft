/************************************************************************
Copyright 2017-present eBay Inc.
Author/Developer(s): Jung-Sang Ahn

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#include "debugging_options.hxx"
#include "fake_network.hxx"
#include "raft_package_fake.hxx"
#include "fake_executer.hxx"

#include "event_awaiter.hxx"
#include "raft_params.hxx"
#include "test_common.h"

#include <stdio.h>

#include <chrono>
#include <thread>

using namespace nuraft;
using namespace raft_functional_common;

using raft_result = cmd_result< ptr<buffer> >;

namespace snapshot_test {

/** Build a one-page final request. Raw mode carries one byte at offset zero. */
static ptr<req_msg> make_final_snapshot_req(RaftPkg& src,
                                            RaftPkg& dst,
                                            ulong snapshot_idx,
                                            snapshot::type format = snapshot::logical_object) {
    ptr<snapshot> snp = cs_new<snapshot>
                        ( snapshot_idx,
                          src.raftServer->get_term(),
                          dst.raftServer->get_config(),
                          format == snapshot::raw_binary ? 1 : 0, format );
    ptr<buffer> data = buffer::alloc(1);
    data->put((byte)0);
    data->pos(0);
    ptr<snapshot_sync_req> sync_req = cs_new<snapshot_sync_req>
                                      ( snp, 0, data, true );
    ptr<log_entry> entry = cs_new<log_entry>
                           ( src.raftServer->get_term(),
                             sync_req->serialize(),
                             log_val_type::snp_sync_req );
    ptr<req_msg> req = cs_new<req_msg>
                       ( src.raftServer->get_term(),
                         msg_type::install_snapshot_request,
                         src.myId,
                         dst.myId,
                         src.raftServer->get_last_log_term(),
                         src.raftServer->get_last_log_idx(),
                         src.raftServer->get_committed_log_idx() );
    req->log_entries().push_back(entry);
    return req;
}

/** A current receiver signals completion without saving. New raw data still uses byte offsets. */
int snapshot_decline_compatibility_test() {
    reset_log_files();
    auto net = cs_new<FakeNetworkBase>();
    RaftPkg leader(net, 1, "S1"), target(net, 2, "S2");
    std::vector<RaftPkg*> all{&leader, &target};
    CHK_Z(launch_servers(all));
    CHK_Z(make_group(all));
    const auto current = target.raftServer->get_committed_log_idx();
    const auto prior = target.getTestSm()->last_snapshot();
    for (auto type : {snapshot::logical_object, snapshot::raw_binary}) {
        auto req = make_final_snapshot_req(leader, target, current, type);
        auto resp = target.fNet->gotMsg(req);
        CHK_NONNULL(resp.get());
        CHK_FALSE(resp->get_accepted());
        CHK_NONNULL(resp->get_ctx().get());
        CHK_TRUE(prior == target.getTestSm()->last_snapshot());
    }
    auto raw = make_final_snapshot_req(leader, target, current + 1, snapshot::raw_binary);
    auto resp = target.fNet->gotMsg(raw);
    CHK_NONNULL(resp.get());
    CHK_TRUE(resp->get_accepted());
    CHK_EQ(ulong(1), resp->get_next_idx());
    CHK_NULL(resp->get_ctx().get());
    CHK_EQ(current + 1, target.getTestSm()->last_snapshot()->get_last_log_idx());
    for (auto pkg : all) pkg->raftServer->shutdown();
    net->destroy();
    return 0;
}

int snapshot_overlapping_finalization_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers(pkgs) );
    CHK_Z( make_group(pkgs) );

    ulong snapshot_idx = s2.raftServer->get_last_log_idx() + 1;
    ptr<req_msg> first_req = make_final_snapshot_req(s1, s2, snapshot_idx);
    ptr<req_msg> second_req = make_final_snapshot_req(s1, s2, snapshot_idx);
    ptr<resp_msg> first_resp;

    debugging_options::get_instance().snapshot_sync_req_sleep_us_ = 500 * 1000;
    std::thread first_finalizer([&]() {
        first_resp = s2.fNet->gotMsg(first_req);
    });

    size_t wait_count = 0;
    while ( !s2.raftServer->is_receiving_snapshot() &&
            wait_count++ < 100 ) {
        TestSuite::sleep_ms(5);
    }
    bool first_finalizer_active = s2.raftServer->is_receiving_snapshot();

    std::chrono::steady_clock::time_point begin =
        std::chrono::steady_clock::now();
    ptr<resp_msg> second_resp = s2.fNet->gotMsg(second_req);
    size_t elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>
                        ( std::chrono::steady_clock::now() - begin ).count();

    CHK_NONNULL( second_resp.get() );
    CHK_FALSE( second_resp->get_accepted() );
    CHK_SM( elapsed_ms, (size_t)250 );

    first_finalizer.join();
    debugging_options::get_instance().snapshot_sync_req_sleep_us_ = 0;

    CHK_TRUE( first_finalizer_active );
    CHK_NONNULL( first_resp.get() );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();

    return 0;
}

int snapshot_stale_finalization_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    RaftPkg s1(f_base, 1, "S1");
    RaftPkg s2(f_base, 2, "S2");
    RaftPkg s3(f_base, 3, "S3");
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers(pkgs) );
    CHK_Z( make_group(pkgs) );

    ulong snapshot_idx = s2.raftServer->get_last_log_idx() + 1;
    ptr<req_msg> req = make_final_snapshot_req(s1, s2, snapshot_idx);
    ptr<resp_msg> resp;

    debugging_options::get_instance().snapshot_sync_req_sleep_us_ = 1000 * 1000;
    std::thread finalizer([&]() {
        resp = s2.fNet->gotMsg(req);
    });

    size_t wait_count = 0;
    while ( !s2.raftServer->is_receiving_snapshot() &&
            wait_count++ < 100 ) {
        TestSuite::sleep_ms(5);
    }

    bool takeover_requested = s2.raftServer->request_leadership();
    s2.fNet->execReqResp();
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    s2.fNet->execReqResp();

    finalizer.join();
    debugging_options::get_instance().snapshot_sync_req_sleep_us_ = 0;

    CHK_TRUE( takeover_requested );
    CHK_TRUE( s2.raftServer->is_leader() );
    CHK_NONNULL( resp.get() );
    CHK_FALSE( resp->get_accepted() );

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();
    f_base->destroy();

    return 0;
}

/** Keep first-attempt input detached and count ordinary callbacks on the fake network thread. */
struct StagingSm : TestSm {
    /** First transfer goes only to a disposable staging cursor. */
    bool staging = true;
    /** Corrupted checkpoint identity in the first disposable attempt. */
    ulong stagedCut = 0;
    /** Ordinary writes must start only after the vetoed transfer has ended. */
    size_t saves = 0;
    /** Number of state-machine installations. */
    size_t installs = 0;

    /** Discard staged objects. Delegate a clean retry to the normal state machine. */
    void save_logical_snp_obj(snapshot& s, ulong& id, buffer& b, bool first, bool last) override {
        if (staging) {
            if (first) {
                buffer_serializer metadata(b);
                metadata.get_u64();
                stagedCut = metadata.get_u64() + 1; // Inject a mismatched cut.
            }
            ++id;
            return;
        }
        ++saves;
        TestSm::save_logical_snp_obj(s, id, b, first, last);
    }

    /** Track any erroneous installation of the declined snapshot. */
    bool apply_snapshot(snapshot& s) override {
        ++installs;
        return TestSm::apply_snapshot(s);
    }
};

/** A rejected staged final page must not compact the follower's log. Both ordinary
 * peers and pending joiners must restart from metadata, independent of voting status.
 */
int snapshot_decline_test(size_t mode) {
    reset_log_files();
    auto net = cs_new<FakeNetworkBase>();
    RaftPkg leader(net, 1, "S1"), voter(net, 2, "S2"), target(net, 3, "S3");
    std::vector<RaftPkg*> all{&leader, &voter, &target};
    const bool joining = mode >= 2;
    const bool learner = mode % 2;
    auto receiver = cs_new<StagingSm>();
    /** Install the staging fixture only at the receiving peer before its server starts. */
    auto setup = [&](RaftPkg* pkg) {
        if (pkg != &target) return;
        pkg->sm = receiver;
        pkg->ctx->state_machine_ = receiver;
        pkg->getTestMgr()->get_srv_config()->set_learner(learner);
    };
    bool armed = false;
    std::vector<ulong> offsets;
    /** Model the failed final SYS comparison of an isolated receive attempt. */
    auto hook = [&](cb_func::Type type, cb_func::Param* p) {
        if (armed && type == cb_func::SaveSnapshot && p->myId == target.myId) {
            auto& req = *static_cast<snapshot_sync_req*>(p->ctx);
            offsets.push_back(req.get_offset());
            if (receiver->staging && req.is_done() &&
                receiver->stagedCut != req.get_snapshot().get_last_log_idx()) {
                receiver->staging = false;
                return cb_func::ReturnNull;
            }
        }
        return cb_default(type, p);
    };
    CHK_Z(launch_servers(all, nullptr, false, hook, setup));
    std::vector<RaftPkg*> initial{&leader, &voter};
    if (!joining) initial.push_back(&target);
    CHK_Z(make_group(initial));
    auto params = leader.raftServer->get_current_params();
    params.return_method_ = raft_params::async_handler;
    leader.raftServer->update_params(params);
    for (size_t i = 0; i < 6; ++i) {
        auto value = buffer::alloc(8);
        value->put(ulong(i));
        leader.raftServer->append_entries({value});
        leader.fNet->execReqResp("S2");
        leader.fNet->execReqResp("S2");
        CHK_Z(wait_for_sm_exec(all, COMMIT_TIMEOUT_SEC));
    }
    armed = true;
    if (joining) leader.raftServer->add_srv(*target.getTestMgr()->get_srv_config());
    else {
        leader.fNet->makeReqFail("S3");
        leader.fTimer->invoke(timer_task_type::heartbeat_timer);
    }
    auto log = target.raftServer->get_log_store();
    const auto start = log->start_index();
    const auto end = log->next_slot();
    /** Compare serialized terms, entry kinds and contents throughout the retained log. */
    auto prefix = [&]() {
        std::vector<std::string> entries;
        for (ulong i = start; i < end; ++i) {
            auto bytes = log->entry_at(i)->serialize();
            entries.emplace_back(reinterpret_cast<const char*>(bytes->data_begin()), bytes->size());
        }
        return entries;
    };
    const auto retained = prefix();
    for (int i = 0; i < 64 && receiver->staging; ++i) leader.fNet->execReqResp();
    CHK_FALSE(receiver->staging);
    CHK_GT(offsets.size(), size_t(1));
    CHK_Z(offsets.front());
    CHK_EQ(offsets.back() + 1, receiver->stagedCut);
    CHK_Z(receiver->saves);
    CHK_Z(receiver->installs);
    CHK_EQ(start, log->start_index());
    CHK_EQ(end, log->next_slot());
    CHK_TRUE(prefix() == retained);
    if (!joining) CHK_GT(end, start);
    const auto count = offsets.size();
    for (int i = 0; i < 64 && offsets.size() == count; ++i) leader.fNet->execReqResp();
    CHK_GT(offsets.size(), count);
    _msg("mode %zu preserved [%lu,%lu) declined %lu retry %lu\n",
         mode, start, end, offsets[count - 1], offsets[count]);
    const auto retry = offsets[count];
    for (int i = 0; i < 64 && !receiver->installs; ++i) leader.fNet->execReqResp();
    for (int i = 0; i < 6; ++i) leader.fNet->execReqResp();
    CHK_Z(wait_for_sm_exec(all, COMMIT_TIMEOUT_SEC));
    // Flush the post-snapshot tail after the membership change commits.
    leader.fTimer->invoke(timer_task_type::heartbeat_timer);
    leader.fNet->execReqResp();
    leader.fNet->execReqResp();
    CHK_Z(wait_for_sm_exec(all, COMMIT_TIMEOUT_SEC));
    const auto member = leader.raftServer->get_srv_config(target.myId);
    for (auto pkg : all) pkg->raftServer->shutdown();
    net->destroy();
    CHK_Z(retry);
    CHK_EQ(size_t(1), receiver->installs);
    CHK_GT(receiver->saves, size_t(0));
    CHK_NONNULL(member.get());
    CHK_EQ(learner, member->is_learner());
    CHK_TRUE(receiver->isSame(*leader.getTestSm()));
    CHK_Z(leader.getTestSm()->getNumOpenedUserCtxs());
    return 0;
}

int snapshot_basic_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (size_t ii=0; ii<5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        exec_args.setMsg(msg);
        exec_args.eaExecuter.invoke();

        // Wait for executer thread.
        TestSuite::sleep_ms(EXECUTOR_WAIT_MS);

        CHK_NULL( exec_args.getMsg().get() );

        // NOTE: Send it to S2 only, S3 will be lagging behind.
        s1.fNet->execReqResp("S2"); // replication.
        s1.fNet->execReqResp("S2"); // commit.
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.
    }
    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();

    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    // There shouldn't be any open snapshot ctx.
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_new_member_restart_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};
    std::vector<RaftPkg*> pkgs_orig = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs_orig ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (size_t ii=0; ii<5; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        exec_args.setMsg(msg);
        exec_args.eaExecuter.invoke();

        // Wait for executer thread.
        TestSuite::sleep_ms(EXECUTOR_WAIT_MS);

        CHK_NULL( exec_args.getMsg().get() );

        s1.fNet->execReqResp(); // replication.
        s1.fNet->execReqResp(); // commit.
        CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.
    }

    // Add S3 to S1.
    s1.raftServer->add_srv(*(s3.getTestMgr()->get_srv_config()));

    // Join req/resp.
    s1.fNet->execReqResp();
    // Add new server, notify existing peers.
    // After getting response, it will make configuration commit.
    s1.fNet->execReqResp();
    // Notify new commit, start snapshot transmission.
    s1.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Shutdown S3.
    s1.dbgLog(" --- shutting down S3 ---");
    s3.raftServer->shutdown();
    s3.fNet->shutdown();
    s1.dbgLog(" --- shut down S3 ---");

    // Trigger heartbeat, to close connection.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();

    // Restart s3.
    s1.dbgLog(" --- restarting S3 ---");
    CHK_Z( launch_servers( {&s3},
                           /* custom_params = */ nullptr,
                           /* restart = */ true ) );
    s1.dbgLog(" --- restarted S3 ---");

    // Trigger heartbeat, to resume snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();

    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    // commit.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more heartbeat.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_manual_creation_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 100;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Remember the current commit index.
    uint64_t committed_index = s1.raftServer->get_committed_log_idx();

    // Create a manual snapshot.
    ulong log_idx = s1.raftServer->create_snapshot();
    CHK_EQ( committed_index, log_idx );
    CHK_EQ( log_idx, s1.raftServer->get_last_snapshot_idx() );

    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp();

    // Send the entire snapshot.
    do {
        s1.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    CHK_EQ( committed_index, s3.getTestSm()->last_snapshot()->get_last_log_idx() );

    // There shouldn't be any open snapshot ctx.
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_creation_index_inversion_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 5;

    // Set a callback function to manually create snapshot,
    // right before the automatic snapshot creation.
    bool manual_snp_creation_succ = false;
    s1.ctx->set_cb_func([&](cb_func::Type t, cb_func::Param* p) -> cb_func::ReturnCode {
        // At the beginning of an automatic snapshot creation,
        // create a manual snapshot, to mimic index inversion.
        if (t != cb_func::Type::SnapshotCreationBegin) {
            return cb_default(t, p);
        }

        // This function should be invoked only once, to avoid
        // infinite recursive call.
        static bool invoked = false;
        if (!invoked) {
            invoked = true;
            ulong log_idx = s1.raftServer->create_snapshot();
            manual_snp_creation_succ = (log_idx > 0);
        }
        return cb_func::ReturnCode::Ok;
    });

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Snapshot creation should have happened only once, by manual creation.
    CHK_TRUE(manual_snp_creation_succ);
    CHK_EQ(1, s1.getTestSm()->getNumSnapshotCreations());

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_scheduled_creation_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 5;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Manually create a snapshot.
    uint64_t log_idx = s1.raftServer->create_snapshot();
    CHK_GT(log_idx, 0);

    // Schedule snapshot creation and wait 500ms, there shouldn't be any progress.
    auto sched_ret = s1.raftServer->schedule_snapshot_creation();
    TestSuite::sleep_ms(500, "wait for async snapshot creation");
    CHK_FALSE(sched_ret->has_result());

    uint64_t last_idx = s1.raftServer->get_last_log_idx();

    // Append more messages asynchronously.
    for (size_t ii = NUM; ii < NUM * 2; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Now it should have the result.
    CHK_TRUE(sched_ret->has_result());
    CHK_EQ(last_idx + 1, sched_ret->get());

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_randomized_creation_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    const size_t NUM = 50;

    raft_params params;
    params.with_randomized_snapshot_creation_enabled(true);
    params.with_election_timeout_lower(0);
    params.with_election_timeout_upper(10000);
    params.with_hb_interval(5000);
    params.with_client_req_timeout(1000000);
    params.with_reserved_log_items(0);
    params.with_snapshot_enabled(NUM);
    params.with_log_sync_stopping_gap(1);

    CHK_Z( launch_servers( pkgs, &params ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        pp->raftServer->update_params(param);
    }

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2, S3
    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp(); // replication.
    s1.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    CHK_NEQ(NUM, s1.getTestSm()->last_snapshot()->get_last_log_idx())
    CHK_NEQ(NUM, s2.getTestSm()->last_snapshot()->get_last_log_idx())
    CHK_NEQ(NUM, s3.getTestSm()->last_snapshot()->get_last_log_idx())

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

int snapshot_close_for_removed_peer_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        // Set quorum to 1 so as to make S1 commits data locally.
        param.custom_commit_quorum_size_ = 1;
        param.custom_election_quorum_size_ = 1;
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }
    // Wait for bg commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Make req to S2 failed.
    s1.fNet->makeReqFailAll("S2");

    // Heartbeat, this will initiate snapshot transfer to S2.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->execReqResp("S2");

    // Now remove S2.
    s1.raftServer->remove_srv(2);

    // Heartbeat, and make request fail.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    s1.fNet->makeReqFailAll("S2");

    // After S2 is removed, the snapshot ctx should be destroyed.
    CHK_Z( s1.getTestSm()->getNumOpenedUserCtxs() );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();

    f_base->destroy();

    return 0;
}

int snapshot_leader_switch_test() {
    reset_log_files();
    ptr<FakeNetworkBase> f_base = cs_new<FakeNetworkBase>();

    std::string s1_addr = "S1";
    std::string s2_addr = "S2";
    std::string s3_addr = "S3";

    RaftPkg s1(f_base, 1, s1_addr);
    RaftPkg s2(f_base, 2, s2_addr);
    RaftPkg s3(f_base, 3, s3_addr);
    std::vector<RaftPkg*> pkgs = {&s1, &s2, &s3};

    CHK_Z( launch_servers( pkgs ) );
    CHK_Z( make_group( pkgs ) );

    // Append a message using separate thread.
    ExecArgs exec_args(&s1);
    TestSuite::ThreadHolder hh(&exec_args, fake_executer, fake_executer_killer);

    for (auto& entry: pkgs) {
        RaftPkg* pp = entry;
        raft_params param = pp->raftServer->get_current_params();
        param.return_method_ = raft_params::async_handler;
        param.snapshot_distance_ = 5;
        if (pp->raftServer->get_id() == 2) {
            // S2: reserve more logs.
            param.reserved_log_items_ = 100;
        }
        pp->raftServer->update_params(param);
    }

    const size_t NUM = 10;

    // Append messages asynchronously.
    std::list< ptr< cmd_result< ptr<buffer> > > > handlers;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s1.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }

    // NOTE: Send it to S2 only, S3 will be lagging behind.
    s1.fNet->execReqResp("S2"); // replication.
    s1.fNet->execReqResp("S2"); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // One more time to make sure.
    s1.fNet->execReqResp("S2");
    s1.fNet->execReqResp("S2");
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Make req to S3 failed.
    s1.fNet->makeReqFail("S3");

    // Trigger heartbeat to S3, it will initiate snapshot transmission.
    s1.fTimer->invoke(timer_task_type::heartbeat_timer);
    // Send a couple of messages.
    s1.fNet->execReqResp();
    s1.fNet->execReqResp();

    // Remember the last log index of S3.
    uint64_t last_log_idx = s3.raftServer->get_last_log_idx();

    // Leader switch from S1 to S2.
    s2.raftServer->request_leadership();
    s2.fNet->execReqResp();

    // Send heartbeat.
    s1.fTimer->invoke( timer_task_type::heartbeat_timer );
    s1.fNet->execReqResp();
    // After getting response of heartbeat, S1 will resign.
    s1.fNet->execReqResp();

    // Now S2 should have received takeover request.
    // Send vote requests.
    s2.fNet->execReqResp();
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Send new config as a new leader.
    s2.fNet->execReqResp();
    // Follow-up: commit.
    s2.fNet->execReqResp();
    // Wait for bg commit for configuration change.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) );

    // Send heartbeat twice.
    for (size_t ii = 0; ii < 2; ++ii) {
        s2.fTimer->invoke( timer_task_type::heartbeat_timer );
        s2.fNet->execReqResp();
        s2.fNet->execReqResp();
    }

    // S3 was in the middle of receiving snapshot, should reject the normal
    // append_entries request. That means, the last log index should remain the same.
    // Instead, S2 should re-initiate snapshot transmission.
    CHK_EQ( last_log_idx, s3.raftServer->get_last_log_idx() );

    // S3 should be in receiving snapshot state.
    CHK_TRUE( s3.raftServer->is_receiving_snapshot() );

    // Make req to S3 failed, and invoke heartbeat.
    // This will re-check the snapshot condition,
    // and should resume the previous snapshot transmission.
    s2.fNet->makeReqFail("S3");
    s2.fTimer->invoke( timer_task_type::heartbeat_timer );

    // Send the entire snapshot.
    do {
        s2.fNet->execReqResp();
    } while (s3.raftServer->is_receiving_snapshot());

    s2.fNet->execReqResp(); // Rest of logs and commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // There shouldn't be any open snapshot ctx.
    CHK_Z( s2.getTestSm()->getNumOpenedUserCtxs() );

    // Append one more log.
    for (size_t ii = NUM; ii < NUM + 1; ++ii) {
        std::string test_msg = "test" + std::to_string(ii);
        ptr<buffer> msg = buffer::alloc(test_msg.size() + 1);
        msg->put(test_msg);
        ptr< cmd_result< ptr<buffer> > > ret =
            s2.raftServer->append_entries( {msg} );

        CHK_TRUE( ret->get_accepted() );

        handlers.push_back(ret);
    }
    s2.fNet->execReqResp(); // replication.
    s2.fNet->execReqResp(); // commit.
    CHK_Z( wait_for_sm_exec(pkgs, COMMIT_TIMEOUT_SEC) ); // commit execution.

    // State machine should be identical.
    CHK_OK( s2.getTestSm()->isSame( *s1.getTestSm() ) );
    CHK_OK( s3.getTestSm()->isSame( *s1.getTestSm() ) );

    print_stats(pkgs);

    s1.raftServer->shutdown();
    s2.raftServer->shutdown();
    s3.raftServer->shutdown();

    fake_executer_killer(&exec_args);
    hh.join();
    CHK_Z( hh.getResult() );

    f_base->destroy();

    return 0;
}

} // namespace snapshot_test
using namespace snapshot_test;

int main(int argc, char* argv[]) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = true;

    // Disable reconnection timer for deterministic test.
    debugging_options::get_instance().disable_reconn_backoff_ = true;

    ts.doTest("snapshot decline compatibility", snapshot_decline_compatibility_test);
    ts.doTest("snapshot decline", snapshot_decline_test,
              TestRange<size_t>(0, 3, 1, StepType::LINEAR));

    ts.doTest( "snapshot basic test",
               snapshot_basic_test );

    ts.doTest( "snapshot new member restart test",
               snapshot_new_member_restart_test );

    ts.doTest( "snapshot manual creation test",
               snapshot_manual_creation_test );

    ts.doTest( "snapshot creation index inversion test",
               snapshot_creation_index_inversion_test );

    ts.doTest( "snapshot scheduled creation test",
               snapshot_scheduled_creation_test );

    ts.doTest( "snapshot randomized creation test",
               snapshot_randomized_creation_test );

    ts.doTest( "snapshot close for removed peer test",
               snapshot_close_for_removed_peer_test );

    ts.doTest( "snapshot leader switch test",
               snapshot_leader_switch_test );

    ts.doTest( "snapshot overlapping finalization test",
               snapshot_overlapping_finalization_test );

    ts.doTest( "snapshot stale finalization test",
               snapshot_stale_finalization_test );

#ifdef ENABLE_RAFT_STATS
    _msg("raft stats: ENABLED\n");
#else
    _msg("raft stats: DISABLED\n");
#endif
    _msg("num allocs: %zu\n"
         "amount of allocs: %zu bytes\n"
         "num active buffers: %zu\n"
         "amount of active buffers: %zu bytes\n",
         raft_server::get_stat_counter("num_buffer_allocs"),
         raft_server::get_stat_counter("amount_buffer_allocs"),
         raft_server::get_stat_counter("num_active_buffers"),
         raft_server::get_stat_counter("amount_active_buffers"));

    return 0;
}

