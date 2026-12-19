"""Unit tests for apply_call / require_meta (ADR-024)."""

from fakeredis import FakeAsyncRedis
from support import BASE, make_event

from features.windows import meta_key, to_epoch_ms, watermark_key
from features.worker import apply_call, apply_event, load_script


async def test_require_meta_zero_applies_without_fs_meta() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    sha = await load_script(redis)
    event = make_event()
    now_ms = to_epoch_ms(BASE)
    assert (
        await apply_event(
            redis,
            sha,
            event,
            partition=0,
            offset=1,
            now_ms=now_ms,
            require_meta=False,
        )
        == "applied"
    )
    assert await redis.exists(meta_key()) == 0
    assert await redis.hget(watermark_key(0), "offset") == "1"


async def test_require_meta_one_still_uninitialized_without_fs_meta() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    sha = await load_script(redis)
    event = make_event()
    now_ms = to_epoch_ms(BASE)
    before = await redis.dbsize()
    assert (
        await apply_event(
            redis,
            sha,
            event,
            partition=0,
            offset=1,
            now_ms=now_ms,
            require_meta=True,
        )
        == "uninitialized"
    )
    assert await redis.dbsize() == before


async def test_apply_call_differs_only_in_require_meta_argv() -> None:
    event = make_event()
    now_ms = to_epoch_ms(BASE)
    keys_w, args_w = apply_call(event, partition=2, offset=9, now_ms=now_ms, require_meta=True)
    keys_r, args_r = apply_call(event, partition=2, offset=9, now_ms=now_ms, require_meta=False)
    assert keys_w == keys_r
    assert args_w[:-1] == args_r[:-1]
    assert args_w[-1] == "1"
    assert args_r[-1] == "0"
    assert len(args_w) == 14
