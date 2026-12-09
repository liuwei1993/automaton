def test_automaton_imports() -> None:
    import automaton

    assert automaton.__doc__ == "节点自动机解释器。"
    assert automaton.Template.__name__ == "Template"
    assert automaton.advance_once.__name__ == "advance_once"
