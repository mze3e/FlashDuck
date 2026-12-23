"""A small browser demo: add tasks, finish them, query them.

    streamlit run example/app.py

Set FLASHDUCK_PATH and FLASHDUCK_REMOTE to choose where the data goes.
"""

import os
import uuid

import streamlit as st

from flashduck import FlashDuckError, Store


@st.cache_resource
def get_store() -> Store:
    store = Store.open(
        os.environ.get("FLASHDUCK_PATH", "demo_data"), os.environ.get("FLASHDUCK_REMOTE")
    )
    store.migrate([(
        "create-tasks",
        lambda tx: tx.create_table(
            "tasks", {"id": "VARCHAR", "title": "VARCHAR", "done": "BOOLEAN"}, "id"
        ),
    )])
    return store


st.title("FlashDuck demo")
store = get_store()

with st.form("add", clear_on_submit=True):
    title = st.text_input("New task")
    if st.form_submit_button("Add") and title.strip():
        store.insert("tasks", {"id": uuid.uuid4().hex, "title": title.strip(), "done": False})

for task in store.query("SELECT * FROM tasks WHERE NOT done ORDER BY title"):
    if st.button(f"Finish: {task['title']}", key=task["id"]):
        try:
            store.update("tasks", task["id"], {"done": True}, expected_version=task["_version"])
        except FlashDuckError as exc:
            st.warning(str(exc))
        else:
            st.rerun()

st.subheader("SQL")
query = st.text_area("SELECT", "SELECT done, count(*) AS tasks FROM tasks GROUP BY done")
try:
    st.dataframe(store.query_df(query))
except Exception as exc:
    st.error(str(exc))
