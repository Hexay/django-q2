import pydoc
import traceback
from multiprocessing import Value
from multiprocessing.process import current_process
from multiprocessing.queues import Queue
from multiprocessing.reduction import ForkingPickler

from django import core
from django.apps.registry import apps
from django.utils import timezone
from django.utils.translation import gettext_lazy as _

try:
    apps.check_apps_ready()
except core.exceptions.AppRegistryNotReady:
    import django

    django.setup()

from django_q.conf import Conf, error_reporter, logger, resource, setproctitle
from django_q.exceptions import TimeoutException
from django_q.signals import post_execute_in_worker, post_spawn, pre_execute
from django_q.timeout import TimeoutHandler
from django_q.utils import close_old_django_connections, get_func_repr

try:
    import psutil
except ImportError:
    psutil = None

try:
    import setproctitle
except ModuleNotFoundError:
    setproctitle = None


def worker(
    task_queue: Queue, result_queue: Queue, timer: Value, timeout: int = Conf.TIMEOUT
):
    """
    Takes a task from the task queue, tries to execute it and puts the result back in
    the result queue
    :param timeout: number of seconds wait for a worker to finish.
    :type task_queue: multiprocessing.Queue
    :type result_queue: multiprocessing.Queue
    :type timer: multiprocessing.Value
    """
    proc_name = current_process().name
    logger.info(
        _("%(proc_name)s ready for work at %(id)s")
        % {"proc_name": proc_name, "id": current_process().pid}
    )
    post_spawn.send(sender="django_q", proc_name=proc_name)
    if setproctitle:
        setproctitle.setproctitle(f"qcluster {proc_name} idle")
    task_count = 0
    if timeout is None:
        timeout = -1
    # Start reading the task queue
    for task in iter(task_queue.get, "STOP"):
        result = None
        timer.value = -1  # Idle
        task_count += 1
        f = task["func"]

        # Log task creation and set process name
        # Get the function from the task
        func_name = get_func_repr(f)
        task_name = task["name"]
        task_desc = _("%(proc_name)s processing %(task_name)s '%(func_name)s'") % {
            "proc_name": proc_name,
            "func_name": func_name,
            "task_name": task_name,
        }
        if "group" in task:
            task_desc += f" [{task['group']}]"
        logger.info(task_desc)

        if setproctitle:
            proc_title = f"qcluster {proc_name} processing {task_name} '{func_name}'"
            if "group" in task:
                proc_title += f" [{task['group']}]"
            setproctitle.setproctitle(proc_title)

        # if it's not an instance try to get it from the string
        if not callable(f):
            # locate() returns None if f cannot be loaded
            f = pydoc.locate(f)
        if not task.get("sync", False):
            close_old_django_connections()
        timer_value = task.pop("timeout", timeout)
        # signal execution
        pre_execute.send(sender="django_q", func=f, task=task)
        # execute the payload
        timer.value = timer_value  # Busy
        if timer.value != -1:
            timer.value += 3  # Add buffer so that guard doesn't kill the process on timeout before it gets processed

        timeout_error = False
        try:
            if f is None:
                # raise a meaningful error if task["func"] is not a valid function
                raise ValueError(f"Function {task['func']} is not defined")
            with TimeoutHandler(timer_value):
                res = f(*task["args"], **task["kwargs"])
            result = (res, True)
        except (Exception, TimeoutException) as e:
            if isinstance(e, TimeoutException):
                timeout_error = True
            message = as_text(e, str, limit=None)
            result = (f"{message} : {traceback.format_exc()}", False)
            if error_reporter:
                error_reporter.report()
            if task.get("sync", False):
                post_execute_in_worker.send(sender="django_q", func=f, task=task)
                raise

        with timer.get_lock():
            # Process result
            task["result"] = result[0]
            task["success"] = result[1]
            task["stopped"] = timezone.now()
            post_execute_in_worker.send(sender="django_q", func=f, task=task)
            make_picklable(task)
            result_queue.put(task)
            if timeout_error:
                # force destroy process due to timeout
                timer.value = 0
                break

            timer.value = -1  # Idle
            if setproctitle:
                setproctitle.setproctitle(f"qcluster {proc_name} idle")
            # Recycle
            if task_count == Conf.RECYCLE or rss_check():
                timer.value = -2  # Recycled
                break
    logger.info(_("%(proc_name)s stopped doing work") % {"proc_name": proc_name})


def make_picklable(task: dict):
    """
    Replaces the parts of a finished task that can't be sent to the monitor.

    The result queue pickles in a background thread, where an error only drops the task: it
    would never be saved or acknowledged, and run again after every `retry` seconds.
    """
    if not pickle_error(task):
        return
    # these could be pickled when the task was queued, but the task may have changed them
    if pickle_error(task["func"]):
        task["func"] = as_text(task["func"], get_func_repr)
    task["args"] = tuple(as_text(v) if pickle_error(v) else v for v in task["args"])
    task["kwargs"] = {
        k: as_text(v) if pickle_error(v) else v for k, v in task["kwargs"].items()
    }
    error = pickle_error(task["result"])
    if error:
        task["result"] = f"The task ran, but its result can't be saved: {error}"
        task["success"] = False
        # the function has finished, another attempt would only repeat its side effects
        task["ack_failure"] = True


def pickle_error(value) -> str:
    try:
        # some objects can be pickled, but not loaded, which would stop the monitor
        ForkingPickler.loads(ForkingPickler.dumps(value))
    except Exception as e:
        return f"{type(e).__name__}: {as_text(e, str)}"
    return ""


def as_text(value, to_text=repr, limit=250) -> str:
    """The default limit fits the `func` column of a saved task."""
    try:
        return to_text(value)[:limit]
    except Exception:
        # for example a model whose __str__ returns None
        return object.__repr__(value)[:limit]


def rss_check():
    if Conf.MAX_RSS:
        if resource:
            return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss >= Conf.MAX_RSS
        elif psutil:
            return psutil.Process().memory_info().rss >= Conf.MAX_RSS * 1024
    return False
