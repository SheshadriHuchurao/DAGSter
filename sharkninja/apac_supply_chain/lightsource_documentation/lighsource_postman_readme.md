# LightSource and Postman

LightSource provides a GraphQL API that both powers the frontend at https://lightsource.ai and is available for customer use via API requests with API keys.
LightSource also provides a Postman collection with some prebuilt example requests to help get you started.
Please ask your Customer Success representative for the latest copy of the collection as well as a copy of the latest GraphQL schema.
For information on how to use GraphQL with Postman, visit the [Postman website](https://learning.postman.com/docs/sending-requests/graphql/graphql-http/#use-postmans-http-request-for-graphql).


## Generating an API Key

To obtain an API Key, log in to your account, select your team, and visit the Team Developer Settings page.
You can find the link to it by expanding the lower left menu, then selecting "Team Preferences", and then picking "Developer Settings" from the sidebar.

From there you can press the "Create new key" button, select your key lifetime from the dropdown, and press "Create"!
The form will change to show you the API Key secret value -- save this in a secure location, as it can not be displayed again.

## Setting up Postman

### Set up the collection

Once you have the collection file downloaded (named "lightsource-api.postman_collection.json"), open Postman and select the Workspace you wish to Import the collection into.
Press the "Import" button next to the workspace name (or from the "File" menu), then find your downloaded file and drag it into the import window.

You should now see a collection named "LightSource API" in the workspace Collections tab.

### Set up environment variables

Now switch to the "Environments" tab in the left sidebar. If your Workspace has an existing environment, you can use that, or you can create a new one by pressing "Create Environment".
For this example we will create a new environment. Let's call it "LightSource Demo".
After renaming the environment, we need to add environment variables so that the collection requests automatically use them.

The current variables supported are:

* `lightsource_base_domain` - usually "lightsource.ai"
* `lightsource_api_key` - this is a UUID-looking string of 36 letters, numbers, and dashes (which must be included as originally presented). It is NOT the 14-character "Name" value.
* `lightsource_email` - your login email*
* `lightsource_password` - your login password*

Add these four variable names as four rows, and mark email, password, and api key as "Sensitive" via the box on the right side of the name cell.

Now fill in the values -- `lightsource_base_domain` is "lightsource.ai", and the others are the text values unique to you.

Press save (or Ctrl + S), and you're ready to make a request!

**Note:** The email and password values can be left blank unless your use case requires the use of the requests from the "Auth and Teams" folder of the collection, which use those credentials instead of your API Key.

## Making your first request!

Switch back to the Collections tab, expand the "LightSource API" collection, expand the "Items" folder, and select "Item Search".
In the upper right corner of the app, find the Environment dropdown and select the environment name that you added your variables to (ex: "LightSource Demo").

Now find the blue "Send" button and send the request!

If you are successful, you should have a `HTTP 200 OK` response with a body like:

```json
{
    "data": {
        "partSearch": {
            "edges": []
        }
    }
}
```

Although there may be more data present depending on your search term and your existing data in the team.

## Troubleshooting

If you instead get a response like:

```json
{
    "errors": [
        {
            "message": "Cannot query field \"nothere\" on type \"PartEdge\".",
            "path": [
                "query",
                "partSearch",
                "edges"
            ]
        }
    ]
}
```

you may have an outdated schema definition or have a typo in your GraphQL query.
Please refer back to your copy of the LightSource `schema.graphql` for information on the data and structures available in the API.


If you got a response of `403 Forbidden` with an empty body, check your credentials.

If you got a response of `200 OK` with a body like:

```json
{
    "errors": [
        {
            "message": "400: Bad Request"
        }
    ],
    "data": null
}
```

then there are a few different reasons that could be the cause of the Bad Request. The most common two are bad credentials or unexpected cookies being sent.

API keys consist of only hex characters (0-9a-f) and dashes, which are required. If you have any characters other than these (such as letters in the alphabet after "F") you will get the 400 error due to invalid key format -- please recheck that you are using a valid API Key secret.

If you are using a valid API key that is correctly input into Postman, then it is likely that you have Cookies polluting your request.
Cookies and API keys are incompatible authentication types, and will always cause your request to be rejected.
To fix this you must empty your Postman "Cookie Jar". First, find the "Cookies" menu in the bottom right of the Postman window.

Open that menu and clear the "SID" and "XSRF" cookie values from the LightSource domain, then retry your request.
You may also disable cookies from your entire Postman configuration by opening "Settings", then "General", then enabling the "Disable Cookies" toggle.
