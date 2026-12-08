# Handling one event

Give the handler one event at a time. For packet input, retain the receiving path and keep borrowed bytes valid while the connection and its callbacks process them. For host output, communicate the result of that send attempt and who owns the bytes afterward.

The connection interprets frame order and changes stream state. The adapter can observe or forward the result. If a send must wait, return control to the owner along with the pending work. [Combining middleware](combining-middleware.md)
