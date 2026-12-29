from threading import RLock
from time import sleep


class TaskError(Exception):
    pass


class UnloadableError(Exception):
    """Can be pickled, but fails to load."""

    def __init__(self, code, message):
        super().__init__(message)


class Mail:
    """Keeps a connection that can't be pickled after sending, like Django's EmailMessage."""

    connection = None

    def send(self):
        self.connection = RLock()
        return 1


class OddMail(Mail):
    """Once sent, its repr() is `text`, and fails without one."""

    def __init__(self, text=None):
        self.text = text

    def __repr__(self):
        return self.text if self.connection else "unsent"


class NoTextError(Exception):
    """Fails in str() and repr(), and is raised again by an attempt to pickle it."""

    def __str__(self):
        return None

    __repr__ = __str__

    def __reduce__(self):
        raise self


def countdown(n):
    while n > 0:
        n -= 1


def multiply(x, y):
    return x * y


def count_letters(tup):
    total = 0
    for word in tup:
        total += len(word)
    return total


def count_letters2(obj):
    return count_letters(obj.get_words())


def word_multiply(x, word=""):
    return len(word) * x


def count_forever():
    while True:
        sleep(0.5)


def get_task_name(task):
    return task.name


def get_user_id(user):
    return user.id


def hello():
    return "hello"


def return_generator():
    return (i for i in range(3))


def return_unloadable():
    return [UnloadableError(17, "refused")]


def return_no_text():
    mail = OddMail()
    mail.send()
    return mail


def return_no_text_error():
    return NoTextError()


def raise_no_text_error():
    raise NoTextError()


def send_mail(mail, fail=False):
    mail.send()
    if fail:
        raise TaskError("this is an exception!")
    return "sent"


def return_falsy_value():
    return []


def result(obj):
    print(f"RESULT HOOK {obj.name} : {obj.result()}")


def raise_exception():
    raise TaskError("this is an exception!")
