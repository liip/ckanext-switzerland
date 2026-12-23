import logging

import ckan.plugins.toolkit as tk
from ckan.logic import NotFound
from ckan.plugins.toolkit import get_or_bust, side_effect_free

log = logging.getLogger(__name__)


@side_effect_free
def ogdch_dataset_by_identifier(context, data_dict):
    user = tk.get_action("get_site_user")({"ignore_auth": True}, {})
    context.update({"user": user["name"]})
    identifier = get_or_bust(data_dict, "identifier")

    param = 'identifier:"%s"' % identifier
    result = tk.get_action("package_search")(context, {"fq": param})
    try:
        return result["results"][0]
    except (KeyError, IndexError, TypeError):
        raise NotFound
