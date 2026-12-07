"""How the MAPLE-K nodes run their callbacks: the callback failure policy.

The business nodes (`managing_system/nodes.py`) decorate each callback with
:func:`safe_callback` and derive from :class:`MapleNode`; neither the policy
nor its failure flag is business behaviour.

rpclpy dispatches events on the node's redis listener thread; an uncaught
exception unwinds that thread's listen loop and the node silently stops
receiving events forever. So the policy depends on whether the node is
observed:

* an unobserved node logs the failure and keeps listening (the callback
  returns None, as before observation existed);
* an observed node re-raises it: rpclpy admits an ``Aborted`` End
  (``callback_exception``) and sets ``node.observation_failed``, so the trial
  cannot be reported as successful.

Either way the node's :attr:`MapleNode.callback_failed` flag is set, so a
harness also sees a failure that happened on a listener thread.
"""
import functools

from rpclpy.node import Node

from managing_system import correlation as corr


def safe_callback(fn):
    """Run a node callback under the loop lock with the failure policy above."""
    @functools.wraps(fn)
    def wrapper(self, msg):
        try:
            with corr.LOCK:
                return fn(self, msg)
        except Exception:
            self.callback_failed = True
            self.logger.exception("%s.%s failed on this event",
                                  type(self).__name__, fn.__name__)
            if self._observation is not None:
                raise
    return wrapper


class MapleNode(Node):
    """A MAPLE-K node: an rpclpy Node that flags a failed callback."""

    callback_failed = False
