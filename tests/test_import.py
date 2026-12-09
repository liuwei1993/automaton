def test_automaton_imports() -> None:
    import automaton

    assert automaton.__doc__ == "节点自动机解释器。"
    assert automaton.Template.__name__ == "Template"
    assert automaton.advance_once.__name__ == "advance_once"


def test_public_names_import_from_the_package() -> None:
    import automaton

    names = [
        "ClaimResult",
        "HeartbeatIntervalError",
        "HumanInterventionRequired",
        "InputConflict",
        "LeaseHeld",
        "LeaseLost",
        "MemoryRepository",
        "NodeOutput",
        "NodeSpec",
        "NotClaimed",
        "OperatorContext",
        "PostgresRepository",
        "RunCancelled",
        "RunHooks",
        "Template",
        "TemplateCatalog",
        "TerminalFailure",
        "VersionConflict",
        "advance_once",
    ]
    assert automaton.__all__ == names
    for name in names:
        assert getattr(automaton, name).__name__ == name
