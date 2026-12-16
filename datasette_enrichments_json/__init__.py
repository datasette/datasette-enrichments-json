from datasette import hookimpl


@hookimpl
def register_enrichments():
    from .arrays import ExplodeArrays
    from .unpack import UnpackJSON

    return [UnpackJSON(), ExplodeArrays()]
