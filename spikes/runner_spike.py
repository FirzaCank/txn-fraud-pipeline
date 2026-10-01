"""Spike: which local runner can run the streaming patterns this design needs. Results are in DECISIONS D2."""

import argparse
import logging
import os

import apache_beam as beam
from apache_beam.coders import StrUtf8Coder
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms import trigger, window
from apache_beam.transforms.periodicsequence import PeriodicImpulse
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec, TimerSpec, on_timer
from apache_beam.utils.timestamp import Duration, Timestamp


def side_list(p, start, stop):
    return (
        p
        | "side_impulse" >> PeriodicImpulse(start_timestamp=start, stop_timestamp=stop, fire_interval=3)
        | "to_version" >> beam.Map(lambda t: int(t))
        | "side_window"
        >> beam.WindowInto(
            window.GlobalWindows(),
            trigger=trigger.Repeatedly(trigger.AfterProcessingTime(1)),
            accumulation_mode=trigger.AccumulationMode.DISCARDING,
        )
    )


def run_side(p, start, stop):
    side = side_list(p, start, stop)
    (
        p
        | "main_impulse"
        >> PeriodicImpulse(start_timestamp=start, stop_timestamp=stop, fire_interval=1, apply_windowing=True)
        | "use_side"
        >> beam.Map(
            lambda t, versions: f"SIDE main={int(t)} side_version={max(versions) if versions else None}",
            versions=beam.pvalue.AsList(side),
        )
        | "print" >> beam.Map(print)
    )


def run_side_fixed(p, start, stop):
    side = (
        p
        | "side_impulse"
        >> PeriodicImpulse(start_timestamp=start, stop_timestamp=stop, fire_interval=3, apply_windowing=True)
        | "to_version" >> beam.Map(lambda t: int(t))
    )
    (
        p
        | "main_impulse"
        >> PeriodicImpulse(start_timestamp=start, stop_timestamp=stop, fire_interval=1, apply_windowing=False)
        | "main_window" >> beam.WindowInto(window.FixedWindows(3))
        | "use_side" >> beam.Map(lambda t, v: f"FIXED main={int(t)} side_version={v}", v=beam.pvalue.AsSingleton(side))
        | "print" >> beam.Map(print)
    )


class Dedupe(beam.DoFn):
    SEEN = ReadModifyWriteStateSpec("seen", StrUtf8Coder())
    EXPIRY = TimerSpec("expiry", beam.TimeDomain.WATERMARK)

    def process(
        self, kv, ts=beam.DoFn.TimestampParam, seen=beam.DoFn.StateParam(SEEN), expiry=beam.DoFn.TimerParam(EXPIRY)
    ):
        key, payload_hash = kv
        first = seen.read()
        if first is None:
            seen.write(payload_hash)
            expiry.set(ts + Duration(seconds=600))
            yield f"DEDUPE first {key}"
        else:
            yield f"DEDUPE {'duplicate' if first == payload_hash else 'conflict'} {key}"

    @on_timer(EXPIRY)
    def clear(self, seen=beam.DoFn.StateParam(SEEN)):
        seen.clear()


def run_state(p, start, stop):
    (
        p
        | "impulse" >> PeriodicImpulse(start_timestamp=start, stop_timestamp=stop, fire_interval=1)
        | "to_kv" >> beam.Map(lambda t: (f"tx{int(t) % 3}", "a" if int(t) % 4 else "b"))
        | "global" >> beam.WindowInto(window.GlobalWindows())
        | "dedupe" >> beam.ParDo(Dedupe())
        | "print" >> beam.Map(print)
    )


def run_pubsub(p, start, stop, with_side):
    sub = f"projects/{os.environ['PUBSUB_PROJECT_ID']}/subscriptions/txn-demo-transactions-pipeline"
    main = p | "read" >> beam.io.ReadFromPubSub(subscription=sub)
    if with_side:
        side = side_list(p, start, stop)
        main = main | "use_side" >> beam.Map(lambda m, versions: m, versions=beam.pvalue.AsList(side))
    main | "count" >> beam.Map(lambda m: print("PUBSUB got", len(m), "bytes"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["side", "side_fixed", "state", "pubsub", "pubsub_side"], required=True)
    parser.add_argument("--runner", default="PrismRunner")
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    start = Timestamp.now()
    stop = start + Duration(seconds=12)
    options = PipelineOptions(runner=args.runner, streaming=True)
    with beam.Pipeline(options=options) as p:
        {"side": run_side, "side_fixed": run_side_fixed, "state": run_state}.get(
            args.mode, lambda p, a, b: run_pubsub(p, a, b, args.mode == "pubsub_side")
        )(p, start, stop)
