"""Isolated worker with cooperative, observable process shutdown."""
import json
import logging
import os
import re
import socket
import signal
import threading

from ml.prediction.service import PredictionService


class StickyStopEvent(threading.Event):
    """Do not lose a shutdown request to the service's startup clear()."""
    def clear(self):
        pass

def install_stop_handlers(service):
    def request_stop(signum, frame):
        service._m6_received_signal = signum
        service._stop.set()
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)


def main():
    logging.basicConfig(level=logging.INFO)
    service = PredictionService()
    service._stop = StickyStopEvent()
    install_stop_handlers(service)
    status = 1
    try:
        run = os.getenv('M6_OBSERVATION_RUN')
        if run is None:
            service.start_consumer()
        else:
            if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', run):
                raise ValueError('invalid observation run')
            def emit(observation):
                receipt = dict(observation, run=run, worker=socket.gethostname())
                logging.info('M6_INITIAL_POSITION=%s', json.dumps(receipt, sort_keys=True))
            service.start_consumer(initial_observer=emit)
        if service._consumer_error is not None:
            raise RuntimeError('prediction worker stopped on a processing or cleanup error')
        status = 0
    finally:
        received = getattr(service, '_m6_received_signal', None)
        if received in (signal.SIGTERM, signal.SIGINT):
            logging.info('M6_SIGNAL_RECEIPT=%s', json.dumps({
                'signal': signal.Signals(received).name, 'run': os.getenv('M6_OBSERVATION_RUN'),
                'worker': socket.gethostname(),
            }, sort_keys=True))
        logging.info('M6_WORKER_EXIT_STATUS=%s', status)
    return status


if __name__ == '__main__':
    raise SystemExit(main())
