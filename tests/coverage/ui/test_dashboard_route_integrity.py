"""Static integrity check for the dashboard GET route table.

Regression guard for the class of bug that left ``api_pnl_attribution()``
referenced by a route lambda after the function was removed: a lambda can be
syntactically valid yet raise ``NameError`` only when that route is requested.

The check parses ``dashboard_server.py`` with :mod:`ast` and never imports or
starts the server, opens a socket, or loads a model.  Every callable referenced
by a route-table value must be bound at module level (definition, assignment,
or import), be a builtin, or be one of the documented ``globals()`` aliases
created at import time.
"""

import ast
import builtins
import importlib.util
import unittest
from pathlib import Path


# Names injected at import time by the module-level loop
#
#     for _alias in (...):
#         globals()[_alias] = _pnl_attribution_summary
#
# near the bottom of dashboard_server.py.  A static scan cannot see those
# bindings, so they are listed here explicitly.  ``test_dynamic_aliases_are_documented``
# keeps this list in sync with the source: adding a new ``globals()`` alias
# must be accompanied by an update here.
DYNAMIC_GLOBALS_ALIASES = frozenset({
    "_pnl_attribution",
    "_compute_pnl_attribution",
    "_get_pnl_attribution",
    "pnl_attribution",
    "pnl_attribution_summary",
    "compute_pnl_attribution",
    "get_pnl_attribution",
    "_total_pnl_summary",
    "_pnl_summary",
})

# Tiny fixture used to prove the checker actually catches the regression it
# guards against (i.e. it does not pass vacuously on the real route table).
SYNTHETIC_SOURCE = '''
def api_health():
    return {"ok": True}


class DashboardHandler:
    def do_GET(self):
        handlers = {
            "/health": lambda: api_health(),
            "/broken": lambda: api_pnl_attribution(),
        }
'''


def source_of_dashboard_server():
    """Read the server source without importing it (no side effects)."""
    spec = importlib.util.find_spec("trading_system.ui.dashboard_server")
    if spec is None or not spec.origin:
        raise AssertionError("cannot locate trading_system.ui.dashboard_server source")
    return Path(spec.origin).read_text(encoding="utf-8")


def find_do_get(tree):
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == "DashboardHandler":
            for child in node.body:
                if isinstance(child, ast.FunctionDef) and child.name == "do_GET":
                    return child
    raise AssertionError("DashboardHandler.do_GET not found in source")


def find_route_table(do_get):
    for stmt in do_get.body:
        if (
            isinstance(stmt, ast.Assign)
            and isinstance(stmt.value, ast.Dict)
            and any(isinstance(t, ast.Name) and t.id == "handlers" for t in stmt.targets)
        ):
            return stmt.value
    raise AssertionError("handlers = {...} dict not found in DashboardHandler.do_GET")


def route_paths(route_table):
    return [
        key.value
        for key in route_table.keys
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
    ]


def called_names(value):
    """Callable names referenced by one route-table value.

    Includes bare function references (``"/ready": api_ready_with_status``)
    as well as names called from lambdas, including nested calls such as
    ``int(_qs(...))``.  Lambda parameters are excluded: they are local, not
    module-level handlers.
    """
    names = {
        node.func.id
        for node in ast.walk(value)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    if isinstance(value, ast.Name):
        names.add(value.id)

    local = set()
    for node in ast.walk(value):
        if isinstance(node, ast.Lambda):
            args = node.args
            for group in (args.posonlyargs, args.args, args.kwonlyargs):
                local.update(arg.arg for arg in group)
            if args.vararg:
                local.add(args.vararg.arg)
            if args.kwarg:
                local.add(args.kwarg.arg)
    return names - local


class ModuleBindings(ast.NodeVisitor):
    """Collect names bound at module scope, ignoring function/class bodies."""

    def __init__(self):
        self.names = set()

    def visit_FunctionDef(self, node):
        self.names.add(node.name)  # do not descend: nested defs are not module-level

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_ClassDef(self, node):
        self.names.add(node.name)  # do not descend: methods are not module-level

    def visit_Lambda(self, node):
        return  # lambda locals are not module-level

    def visit_Import(self, node):
        for alias in node.names:
            self.names.add(alias.asname or alias.name.split(".", 1)[0])

    def visit_ImportFrom(self, node):
        for alias in node.names:
            if alias.name != "*":  # a star import has no statically known names
                self.names.add(alias.asname or alias.name)

    def visit_Assign(self, node):
        for target in node.targets:
            self.bind_target(target)
        self.generic_visit(node)

    def visit_AnnAssign(self, node):
        self.bind_target(node.target)
        self.generic_visit(node)

    def visit_NamedExpr(self, node):
        self.bind_target(node.target)
        self.generic_visit(node)

    def visit_For(self, node):
        self.bind_target(node.target)  # e.g. the `_alias` loop at module bottom
        self.generic_visit(node)

    visit_AsyncFor = visit_For

    def visit_With(self, node):
        for item in node.items:
            if item.optional_vars is not None:
                self.bind_target(item.optional_vars)
        self.generic_visit(node)

    visit_AsyncWith = visit_With

    def visit_ExceptHandler(self, node):
        if node.name:
            self.names.add(node.name)
        self.generic_visit(node)

    def bind_target(self, target):
        if isinstance(target, ast.Name):
            self.names.add(target.id)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for element in target.elts:
                self.bind_target(element)


class GlobalsAliases(ast.NodeVisitor):
    """Collect string keys assigned through ``globals()[...]`` at module scope."""

    def __init__(self, loop_values):
        self.aliases = set()
        self.loop_values = loop_values

    def visit_FunctionDef(self, node):
        return

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_ClassDef(self, node):
        return

    def visit_Lambda(self, node):
        return

    def visit_Subscript(self, node):
        base = node.value
        is_globals = (
            isinstance(base, ast.Name) and base.id == "globals"
        ) or (
            isinstance(base, ast.Call)
            and isinstance(base.func, ast.Name)
            and base.func.id == "globals"
        )
        if is_globals:
            key = node.slice
            if isinstance(key, ast.Constant) and isinstance(key.value, str):
                self.aliases.add(key.value)
            elif isinstance(key, ast.Name):
                # e.g. globals()[_alias] inside `for _alias in (...)`.
                self.aliases.update(self.loop_values.get(key.id, ()))
        self.generic_visit(node)


class LoopStringValues(ast.NodeVisitor):
    """Map module-level loop variables to their literal string values."""

    def __init__(self):
        self.values = {}

    def visit_FunctionDef(self, node):
        return

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_ClassDef(self, node):
        return

    def visit_Lambda(self, node):
        return

    def visit_For(self, node):
        if isinstance(node.target, ast.Name) and isinstance(node.iter, (ast.Tuple, ast.List)):
            strings = {
                element.value
                for element in node.iter.elts
                if isinstance(element, ast.Constant) and isinstance(element.value, str)
            }
            if strings:
                self.values[node.target.id] = strings
        self.generic_visit(node)

    visit_AsyncFor = visit_For


def globals_aliases(tree):
    loops = LoopStringValues()
    loops.visit(tree)
    visitor = GlobalsAliases(loops.values)
    visitor.visit(tree)
    return visitor.aliases


def undefined_route_handlers(source):
    """Map each undefined callable name to the routes that reference it."""
    tree = ast.parse(source)
    route_table = find_route_table(find_do_get(tree))
    bindings = ModuleBindings()
    bindings.visit(tree)
    allowed = bindings.names | set(dir(builtins)) | globals_aliases(tree)

    undefined = {}
    for key, value in zip(route_table.keys, route_table.values):
        path = key.value if isinstance(key, ast.Constant) else "<non-literal route>"
        for name in sorted(called_names(value)):
            if name not in allowed:
                undefined.setdefault(name, []).append(path)
    return undefined


class TestDashboardRouteHandlerIntegrity(unittest.TestCase):
    def test_route_table_is_populated(self):
        tree = ast.parse(source_of_dashboard_server())
        paths = route_paths(find_route_table(find_do_get(tree)))
        self.assertGreater(len(paths), 20)
        self.assertIn("/pnl/attribution", paths)

    def test_dynamic_aliases_are_documented(self):
        """New globals() aliases must be added to DYNAMIC_GLOBALS_ALIASES."""
        self.assertEqual(globals_aliases(ast.parse(source_of_dashboard_server())),
                         set(DYNAMIC_GLOBALS_ALIASES))

    def test_every_route_callable_resolves(self):
        undefined = undefined_route_handlers(source_of_dashboard_server())
        self.assertEqual(undefined, {},
                         msg="undefined handlers referenced by GET routes: " + repr(undefined))

    def test_checker_detects_undefined_handler(self):
        """The guard fails on the api_pnl_attribution-style regression."""
        self.assertEqual(
            undefined_route_handlers(SYNTHETIC_SOURCE),
            {"api_pnl_attribution": ["/broken"]},
        )


if __name__ == "__main__":
    unittest.main()
