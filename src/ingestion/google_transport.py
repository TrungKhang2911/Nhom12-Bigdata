"""Bound Google scraper calls, including parsing, using an isolated process."""
import multiprocessing


def _worker(connection, operation, app_id, kwargs):
    try:
        from google_play_scraper import app, reviews
        result = {'app': app, 'reviews': reviews}[operation](app_id, **kwargs)
        connection.send((True, result))
    except Exception as exc:
        connection.send((False, exc))
    finally:
        connection.close()


def call(operation, app_id, kwargs, timeout=45.0):
    """No global socket settings or monkeypatching of library HTTP internals."""
    context = multiprocessing.get_context('spawn')
    parent, child = context.Pipe(duplex=False)
    process = context.Process(target=_worker, args=(child, operation, app_id, kwargs), daemon=True)
    try:
        process.start()
        child.close()
        if not parent.poll(timeout):
            raise TimeoutError(f'Google {operation} exceeded {timeout}s for {app_id}')
        try:
            success, payload = parent.recv()
        except EOFError as exc:
            raise RuntimeError('Google worker exited without a result') from exc
        if not success:
            raise payload
        return payload
    finally:
        parent.close()
        child.close()
        if process.pid is not None:
            process.join(timeout=0.2)
            if process.is_alive():
                process.terminate()
                process.join(timeout=5)
            process.close()



def _persistent_worker(connection):
    try:
        from google_play_scraper import app, reviews
        operations = {'app': app, 'reviews': reviews}
        while True:
            try:
                message = connection.recv()
            except EOFError:
                break
            if message is None:
                break
            operation, app_id, kwargs = message
            try:
                payload = operations[operation](app_id, **kwargs)
                response = (True, payload)
            except Exception as exc:
                response = (False, exc)
            connection.send(response)
    finally:
        connection.close()


class PersistentGoogleClient:
    """Reuse one isolated worker; terminate/recreate it after any IPC timeout."""

    def __init__(self):
        self.process = None
        self.connection = None

    def _start(self):
        context = multiprocessing.get_context('spawn')
        parent, child = context.Pipe(duplex=True)
        process = context.Process(target=_persistent_worker, args=(child,), daemon=True)
        try:
            process.start()
        except BaseException:
            parent.close()
            child.close()
            process.close()
            raise
        child.close()
        self.connection = parent
        self.process = process

    def call(self, operation, app_id, kwargs, timeout=45.0):
        if self.process is None:
            self._start()
        try:
            self.connection.send((operation, app_id, kwargs))
            if not self.connection.poll(timeout):
                raise TimeoutError(f'Google {operation} exceeded {timeout}s for {app_id}')
            success, payload = self.connection.recv()
        except (OSError, EOFError, TimeoutError):
            self.close(graceful=False)
            raise
        if not success:
            raise payload
        return payload

    def close(self, graceful=True):
        process, connection = self.process, self.connection
        self.process = self.connection = None
        if connection is not None:
            if graceful:
                try:
                    connection.send(None)
                except (OSError, EOFError):
                    pass
            connection.close()
        if process is not None:
            process.join(timeout=0.2)
            if process.is_alive():
                process.terminate()
                process.join(timeout=5)
            process.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
