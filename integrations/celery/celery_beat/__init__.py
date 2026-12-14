"""celery-beat: Celery broker (Kombu transport) + result backend on BEAT.

    import celery_beat  # registers 'beat' broker transport alias
    app.conf.broker_url = 'beat://127.0.0.1:5555/0'
    app.conf.result_backend = 'beat://127.0.0.1:5555/0'

The result backend also resolves through the ``celery.result_backends``
entry point when the package is installed; without installing use
``celery_beat.backend:BeatBackend+beat://127.0.0.1:5555/0``.
"""
from kombu.transport import TRANSPORT_ALIASES

TRANSPORT_ALIASES.setdefault(
    'beat', 'celery_beat.transport:Transport')

__version__ = '0.1.0'
__all__ = ['__version__']
